//! Decides over the documents of a migrated realm from what all its nodes hold. What one node closed
//! is closed for all, and what one node has is kept.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::join::{Differences, Values, assignment, document_name, holds, new_values, old_values};
use super::part::NodePart;
use super::registers::{RegisterWrite, settle_writes, writer_view};
use super::{DecisionError, refused};
use aruna_core::admin_documents::{
    AdminDocumentOperation, AdminDocumentTarget, AdminRoleDefinition,
};
use aruna_core::document::DocumentTarget;
use aruna_core::federation::{Signable, Signed, Signer};
use aruna_core::id::NodeId;
use aruna_core::id_mint::NewEvent;
use aruna_core::reducer::AdminDocumentState;
use aruna_core::reducer::paths::{CONFIG_FEDERATION_PATH, group_user_path, parse_group_role};
use aruna_core::state_event::{StateEvent, StatedDocument};
use aruna_core::storage_entries::reducer_state_key;
use aruna_core::structs::identity::auth::{Actor, NodeCapabilities, Permission, Role};
use aruna_core::structs::identity::features::{Feature, FeatureMode};
use aruna_core::structs::identity::realm::{RealmConfigDocument, RealmId, RealmNodeKind};
use aruna_core::structs::identity::user::User;
use aruna_core::types::{Key, RoleId};
use aruna_core::user::id::UserId;
use aruna_core::user::validation::DEACTIVATED_ATTRIBUTE;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
use std::str::FromStr;
use ulid::Ulid;

/// How often this realm left its earlier events behind.
const CUT: u64 = 1;

/// The decided documents of a realm, for each of its nodes.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct RealmDecision {
    pub realm_id: RealmId,
    /// The nodes that had a part in it, each with the sum of its part.
    pub members: Vec<(NodeId, [u8; 32])>,
    pub events: Vec<Signed<StateEvent>>,
    /// The last writes of secrets and settings that some node lacks.
    pub writes: Vec<RegisterWrite>,
    /// What every node deletes: replaced saves of vaults and older writes of secrets.
    pub dropped: Vec<DocumentTarget>,
    /// What an operator has to know, in plain words.
    pub report: Vec<String>,
}

impl Signable for RealmDecision {
    const DOMAIN: &'static str = "aruna-realm-decision-v1";
    fn realm_id(&self) -> RealmId {
        self.realm_id
    }
}

/// The joined documents and what they change.
#[derive(Debug, PartialEq)]
pub struct Decision {
    pub states: Vec<AdminDocumentState>,
    pub differences: Differences,
}

/// What a node does next, by the parts that it knows.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum NextStep {
    /// Another node decides.
    Ask(NodeId),
    /// This node decides and still lacks the parts of these.
    Gather(Vec<NodeId>),
    /// This node decides and has all parts.
    Decide,
}

/// The step of the node `local` after it got `parts`, its own among them. The management node with
/// the lowest id decides, of all that the joined settings name and that are not `gone` for good.
pub fn next_step(
    parts: &[NodePart],
    gone: &BTreeSet<NodeId>,
    local: NodeId,
) -> Result<NextStep, DecisionError> {
    let config = joined_config(parts)?;
    let members = config.sync_eligible_nodes();
    let members = members.map_err(|error| refused(error.to_string()))?;
    let managers = config.nodes.iter();
    let managers = managers.filter(|node| node.kind == RealmNodeKind::Management);
    let managers = managers.filter_map(|node| NodeId::from_str(&node.node_id).ok());
    match managers.filter(|node| !gone.contains(node)).min() {
        None => Err(refused(
            "the realm has no management node left, and only such a node can decide".to_string(),
        )),
        Some(first) if first != local => Ok(NextStep::Ask(first)),
        Some(_) => {
            let known: BTreeSet<_> = parts.iter().map(|part| part.node_id).collect();
            let missing: Vec<_> = (members.into_iter())
                .filter(|node| !known.contains(node) && !gone.contains(node))
                .collect();
            Ok(match missing.is_empty() {
                true => NextStep::Decide,
                false => NextStep::Gather(missing),
            })
        }
    }
}

/// The other nodes of the realm by these `parts` that are not `gone`.
pub fn remaining_nodes(
    parts: &[NodePart],
    gone: &BTreeSet<NodeId>,
    local: NodeId,
) -> Result<Vec<NodeId>, DecisionError> {
    let members = joined_config(parts)?.sync_eligible_nodes();
    let members = members.map_err(|error| refused(error.to_string()))?;
    let remains = |node: &NodeId| *node != local && !gone.contains(node);
    Ok(members.into_iter().filter(remains).collect())
}

/// The settings that the nodes of `parts` hold together.
pub fn joined_config(parts: &[NodePart]) -> Result<RealmConfigDocument, DecisionError> {
    let is_config = |state: &&AdminDocumentState| {
        matches!(state.target, AdminDocumentTarget::RealmConfig { .. })
    };
    let states = parts.iter().flat_map(|part| &part.states).filter(is_config);
    let states: Vec<_> = states.cloned().collect();
    let mut joined = AdminDocumentState::joined(&states);
    // Two values side by side say nothing about the nodes.
    if let (Some(state), Some(part)) = (&mut joined, parts.first()) {
        let event = || NewEvent {
            id: Ulid::nil(),
            series: 0,
        };
        while state.settle(part.node_id, event()).is_some() {}
    }
    (joined.as_ref().and_then(whole_config))
        .ok_or_else(|| refused("the realm has no readable settings".to_string()))
}

impl RealmDecision {
    /// Decides over the `parts` of all nodes but those that are `gone` for good, as the node
    /// `decider` that holds the `key` of the realm. `new_id` makes the ids of events.
    pub fn of(
        mut parts: Vec<NodePart>,
        gone: &BTreeSet<NodeId>,
        (decider, key): (NodeId, &NodeCapabilities),
        mut new_id: impl FnMut() -> Ulid,
    ) -> Result<Signed<Self>, DecisionError> {
        // The order of the parts must not matter.
        parts.sort_by_key(|part| part.node_id);
        check_parts(&parts)?;
        let realm_id = parts[0].realm_id;
        let sum = |part: &NodePart| Ok((part.node_id, part.sum()?));
        let members = parts
            .iter()
            .map(sum)
            .collect::<Result<_, DecisionError>>()?;
        let mut decision = Decision::of(&parts, gone, decider, &mut new_id)?;
        decision.renew_descriptor(key, &realm_id)?;
        let events = decision.sign(key, realm_id, &mut new_id)?;
        let config = decision
            .states
            .iter()
            .find(|state| whole_config(state).is_some());
        let view = config.map(writer_view).unwrap_or_default();
        let servers = parts
            .iter()
            .filter_map(|part| Some((part.node_id, part.writes.as_deref()?)));
        let writes = settle_writes(&servers.collect::<Vec<_>>(), &view);
        let mut dropped = proven_saves(&parts, &decision.states)?;
        dropped.extend(writes.dropped);
        let told = decision.differences.to_string();
        let mut report: Vec<_> = gone.iter().map(gone_line).collect();
        report.extend(told.lines().map(str::to_string));
        report.extend(writes.told);
        let decision = Self {
            realm_id,
            members,
            events,
            writes: writes.stored,
            dropped,
            report,
        };
        let signed = Signed::sign(decision, key).map_err(|error| refused(error.to_string()))?;
        match signed.signer {
            Signer::Realm => Ok(signed),
            _ => Err(refused(
                "only a management node holds the key of the realm".to_string(),
            )),
        }
    }

    /// What the node of `own` takes from the `signed` decision: the documents of the whole realm and
    /// of its own shards. Refuses one that another realm made, or that did not know this part.
    pub fn checked(
        signed: &Signed<Self>,
        own: &NodePart,
    ) -> Result<Vec<Signed<StateEvent>>, DecisionError> {
        let decision = &signed.payload;
        if signed.signer != Signer::Realm || signed.verify(&own.realm_id).is_err() {
            return Err(refused(
                "the key of the realm did not sign the decision".to_string(),
            ));
        }
        let mut members = decision.members.iter();
        match members.find(|(node_id, _)| *node_id == own.node_id) {
            None => {
                return Err(refused(
                    "the realm decided without this node, so it stays closed. It can only join again \
                     as a new node with an empty folder"
                        .to_string(),
                ));
            }
            Some((_, sum)) if *sum != own.sum()? => {
                return Err(refused(
                    "the realm decided with an earlier migration of this node. Migrate all its nodes \
                     again"
                        .to_string(),
                ));
            }
            Some(_) => {}
        }
        let mut states = decision.events.iter().map(|event| &event.payload.state);
        let config = states.find_map(whole_config);
        let config = config.ok_or_else(|| refused("the decision holds no settings".to_string()))?;
        let mut held = Vec::new();
        for event in &decision.events {
            if holds(&config, &event.payload.sync_target(), own.node_id)? {
                held.push(event.clone());
            }
        }
        Ok(held)
    }
}

/// What the report says about the node `gone`, whose part nobody has.
fn gone_line(gone: &NodeId) -> String {
    format!(
        "Node {gone} was left out and is no server of this realm any more. Nobody could compare what \
         only it knew: a right that it had taken back or refused can count again, and changes that it \
         had not sent are lost, as is every file that only it had. If it comes back, it stays closed"
    )
}

/// The replaced saves of vaults. Only a node that holds their shard by the decided `states` can
/// publish the later save, so the word of another one counts for nothing.
fn proven_saves(
    nodes: &[NodePart],
    states: &[AdminDocumentState],
) -> Result<Vec<DocumentTarget>, DecisionError> {
    let config = states.iter().find_map(whole_config);
    let config = config.ok_or_else(|| refused("the decision holds no settings".to_string()))?;
    let mut proven = Vec::new();
    for node in nodes {
        for save in &node.replaced_saves {
            if holds(&config, save, node.node_id)? {
                proven.push(save.clone());
            }
        }
    }
    Ok(proven)
}

/// Refuses parts that do not belong together.
fn check_parts(parts: &[NodePart]) -> Result<(), DecisionError> {
    let Some(first) = parts.first() else {
        return Err(refused("no node brought its part".to_string()));
    };
    for pair in parts.windows(2) {
        if pair[0].realm_id != pair[1].realm_id {
            return Err(refused("the nodes are of different realms".to_string()));
        }
        if pair[0].node_id == pair[1].node_id {
            return Err(refused(format!(
                "two parts are of node {}",
                pair[0].node_id
            )));
        }
    }
    let mut parts = parts.iter();
    match parts.find(|part| part.writes.is_some() != first.writes.is_some()) {
        None => Ok(()),
        // Its rights and settings mean something else.
        Some(other) => Err(refused(format!(
            "one of the nodes {} and {} comes from release 3.0.0-alpha.159 and the other one from a \
             later one",
            first.node_id, other.node_id
        ))),
    }
}

impl Decision {
    /// Joins what the `nodes` hold, as a decision of the node `decider`. Only nodes that are `gone`
    /// may be missing.
    pub fn of(
        nodes: &[NodePart],
        gone: &BTreeSet<NodeId>,
        decider: NodeId,
        new_id: &mut impl FnMut() -> Ulid,
    ) -> Result<Self, DecisionError> {
        if !nodes.iter().any(|node| node.node_id == decider) {
            return Err(refused("the part of this node is missing".to_string()));
        }
        let mut new_event = || NewEvent {
            id: new_id(),
            series: 0,
        };
        let mut documents: BTreeMap<Key, Vec<AdminDocumentState>> = BTreeMap::new();
        for state in nodes.iter().flat_map(|node| &node.states) {
            let states = documents
                .entry(reducer_state_key(&state.target))
                .or_default();
            states.push(state.clone());
        }
        let joined = (documents.into_values()).filter_map(|held| AdminDocumentState::joined(&held));
        // Of some documents only the clock of refused changes is left.
        let mut states: Vec<_> = joined.filter(|state| !state.unwritten()).collect();
        let mut differences = Differences::default();
        for state in &mut states {
            while let Some(path) = state.settle(decider, new_event()) {
                let document = document_name(state);
                differences.added.push(format!(
                    "{document}: two changes gave `{path}` side by side, and the later one counts"
                ));
            }
        }
        let config = states.iter().find_map(whole_config);
        let config =
            config.ok_or_else(|| refused("the realm has no readable settings".to_string()))?;
        check_nodes(&config, nodes, gone)?;
        let left = states
            .iter_mut()
            .find(|state| whole_config(state).is_some());
        if let Some(state) = left.filter(|_| !gone.is_empty()) {
            for node_id in gone {
                let op = AdminDocumentOperation::ConfigNodeRemoved {
                    node_id: *node_id,
                    cutoffs: Vec::new(),
                };
                let actor = decider_actor(decider, config.realm_id);
                let removed = state.apply_operation(&actor, op, new_event());
                let removed = removed.map_err(|error| refused(error.to_string()))?;
                state.drop_holders(gone, removed.dot());
            }
        }
        let mut changes = config.placement_transitions.iter();
        if changes.any(|change| !change.is_terminal()) {
            let reason =
                "the joined settings of the realm hold an unfinished change of the placement";
            return Err(refused(reason.to_string()));
        }
        let off = states.iter().filter_map(|state| match state.target {
            AdminDocumentTarget::User { user_id } => Some(state.whole_user(user_id)),
            _ => None,
        });
        let off = off.filter(User::is_deactivated).map(|user| user.user_id);
        let off: BTreeSet<UserId> = off.collect();
        let before = nodes.iter().map(|node| off_before(node, &off, &config));
        let before = before.collect::<Result<Vec<_>, _>>()?;
        for state in &mut states {
            let joined = state.clone();
            complete(state, nodes, &mut differences.added);
            // For the later release a hidden compute page meant a realm without runs already.
            if nodes.iter().all(|node| node.writes.is_none()) {
                keep_runs(state, decider, new_event(), &mut differences.added)?;
            }
            let actor = decider_actor(decider, config.realm_id);
            let denied = withhold(state, nodes, &actor, &mut new_event)?;
            let nodes_before = nodes.iter().zip(&before);
            if let Some(op) = lost_administrator(state, (&off, &denied), nodes_before)? {
                let applied = state.apply_operation(&actor, op, new_event());
                applied.map_err(|error| refused(error.to_string()))?;
                differences.added.push(format!(
                    "{}: the nodes removed, refused or switched off all its administrators, so its \
                     owner or the one appointed last has the role",
                    document_name(state)
                ));
            }
            differences.compare(&joined, state, nodes, &config)?;
        }
        differences.find_lost(&states, nodes);
        Ok(Self {
            states,
            differences,
        })
    }

    /// Signs the public description of the realm again if its signature covers an earlier form of
    /// it, which no registry and no other realm accepts any more.
    fn renew_descriptor(
        &mut self,
        key: &NodeCapabilities,
        realm_id: &RealmId,
    ) -> Result<(), DecisionError> {
        for state in &mut self.states {
            let Some(mut settings) = state.materialized_realm_federation() else {
                continue;
            };
            let facts = &settings.descriptor.payload;
            let is_earlier = facts.contact.is_none() && facts.login_providers.is_empty();
            if !is_earlier || settings.descriptor.verify(realm_id).is_ok() {
                continue;
            }
            let signed = Signed::sign(settings.descriptor.payload, key);
            settings.descriptor = signed.map_err(|error| refused(error.to_string()))?;
            let text =
                serde_json::to_string(&settings).map_err(|error| refused(error.to_string()))?;
            if let Some(version) = state.user_subject_ids.get_mut(CONFIG_FEDERATION_PATH) {
                version.value = Some(text);
            }
        }
        Ok(())
    }

    fn sign(
        &self,
        key: &NodeCapabilities,
        realm_id: RealmId,
        new_id: &mut impl FnMut() -> Ulid,
    ) -> Result<Vec<Signed<StateEvent>>, DecisionError> {
        let sign = |state: &AdminDocumentState| {
            let event = StateEvent {
                event_id: new_id(),
                realm_id,
                cut: CUT,
                state: state.clone(),
            };
            let name = document_name(state);
            (event.sign(key)).map_err(|error| refused(format!("{name}: {error}")))
        };
        self.states.iter().map(sign).collect()
    }
}

/// Refuses a decision without a node of the realm that is not `gone`, since nobody would see what it
/// lacks.
fn check_nodes(
    config: &RealmConfigDocument,
    nodes: &[NodePart],
    gone: &BTreeSet<NodeId>,
) -> Result<(), DecisionError> {
    let members = config.sync_eligible_nodes();
    let members: BTreeSet<_> = (members.map_err(|error| refused(error.to_string()))?)
        .into_iter()
        .collect();
    let nodes: BTreeSet<_> = nodes.iter().map(|node| node.node_id).collect();
    let mut missing = members.difference(&nodes);
    if let Some(node_id) = missing.find(|node| !gone.contains(*node)) {
        return Err(refused(format!("the part of node {node_id} is missing")));
    }
    match nodes.difference(&members).next() {
        Some(node_id) => Err(refused(format!("node {node_id} is not in this realm"))),
        None => Ok(()),
    }
}

/// Gives a joined document what the old release left out, each time with a line about it.
fn complete(joined: &mut AdminDocumentState, nodes: &[NodePart], added: &mut Vec<String>) {
    let roles = nodes.iter().flat_map(|node| &node.roles);
    let roles = roles.filter(|(target, _)| *target == joined.target);
    let mut stored: BTreeMap<RoleId, Vec<&Role>> = BTreeMap::new();
    for role in roles.flat_map(|(_, roles)| roles) {
        stored.entry(role.role_id).or_default().push(role);
    }
    for (role_id, roles) in stored {
        let first = AdminRoleDefinition::from(roles[0]);
        let is_same = roles
            .iter()
            .all(|role| AdminRoleDefinition::from(*role) == first);
        if joined.define_role(&shared_role(&roles)) {
            let differ = match is_same {
                true => "",
                false => "; the nodes store different ones, and only what all of them allow counts",
            };
            let (document, name) = (document_name(joined), &first.name);
            added.push(format!(
                "{document}: the role {role_id} ({name:?}) gets the definition stored beside it{differ}"
            ));
        }
    }
}

/// The first of the definitions `roles` of one role, with only what all of them allow.
fn shared_role(roles: &[&Role]) -> Role {
    let mut shared = roles[0].clone();
    for role in roles {
        let denied = role.permissions.iter();
        let denied = denied.filter(|(_, permission)| **permission == Permission::DENY);
        let denied = denied.map(|(path, permission)| (path.clone(), permission.clone()));
        shared.permissions.extend(denied);
    }
    for role in roles {
        shared.permissions.retain(|path, permission| {
            match (&*permission, role.permissions.get(path)) {
                (Permission::DENY, _) => true,
                (_, None | Some(Permission::DENY)) => false,
                (_, Some(Permission::READ)) => {
                    *permission = Permission::READ;
                    true
                }
                (_, Some(Permission::WRITE)) => true,
            }
        });
    }
    shared
}

/// Takes back each role and membership that a node had judged and refused, and answers these
/// memberships. The owner of a group and the nodes of the realm stay, and the report names them.
fn withhold(
    joined: &mut AdminDocumentState,
    nodes: &[NodePart],
    actor: &Actor,
    new_event: &mut impl FnMut() -> NewEvent,
) -> Result<BTreeSet<(RoleId, UserId)>, DecisionError> {
    // An event that the clock of a node only passed was lost there, which refuses nothing.
    let unheard = AdminDocumentState::new(joined.target.clone());
    let mut denied = BTreeSet::new();
    for node in nodes {
        let held = node
            .states
            .iter()
            .find(|state| state.target == joined.target);
        let changes = node.open_changes.iter();
        let changes =
            changes.filter(|change| change.target == joined.target && change.cause.denies());
        let held = held.unwrap_or(&unheard);
        let changes = changes.map(|change| change.event_id);
        let changes = changes
            .filter(|id| !held.applied_event_ids.contains(id))
            .collect();
        // A node that gave the same membership by itself does not refuse it any more.
        let gives = |path: &String| {
            assignment(path).is_some() && matches!(held.live_values().get(path), Some(Some(_)))
        };
        let paths = joined.refused_paths(&unheard, &changes).into_iter();
        denied.extend(paths.filter(|path| !gives(path)));
    }
    let of_group = matches!(joined.target, AdminDocumentTarget::Group { .. });
    for path in &denied {
        let op = match (assignment(path), parse_group_role(path)) {
            (Some((role_id, user_id)), _) if of_group => {
                AdminDocumentOperation::GroupAssignmentRemoved { role_id, user_id }
            }
            (Some((role_id, user_id)), _) => {
                AdminDocumentOperation::RealmAssignmentRemoved { role_id, user_id }
            }
            (None, Some(role_id)) => AdminDocumentOperation::GroupRoleRemoved { role_id },
            (None, None) => continue,
        };
        (joined.apply_operation(actor, op, new_event()))
            .map_err(|error| refused(error.to_string()))?;
    }
    Ok(denied.iter().filter_map(|path| assignment(path)).collect())
}

/// The node `decider` as the author of what the decision adds.
fn decider_actor(decider: NodeId, realm_id: RealmId) -> Actor {
    Actor {
        node_id: decider,
        user_id: UserId::nil(realm_id),
        realm_id,
    }
}

/// Keeps the runs of a realm on whose portal hides the compute page, which this release would read
/// as a realm without runs.
fn keep_runs(
    joined: &mut AdminDocumentState,
    decider: NodeId,
    event: NewEvent,
    added: &mut Vec<String>,
) -> Result<(), DecisionError> {
    let Some(config) = whole_config(joined) else {
        return Ok(());
    };
    if hides_compute(&config) && !config.features.contains_key(&Feature::Runs) {
        let mut features = config.features;
        features.insert(Feature::Runs, KEPT_RUNS);
        let actor = decider_actor(decider, config.realm_id);
        let op = AdminDocumentOperation::ConfigFeaturesSet { features };
        (joined.apply_operation(&actor, op, event)).map_err(|error| refused(error.to_string()))?;
        added.push(
            "The portal of this realm hides the compute page. This release would read that as no \
             runs, so runs were kept on. To turn them off, set `runs` to `forced_off` in \
             `PUT /system/realm/features`, which replaces the whole list"
                .to_string(),
        );
    }
    Ok(())
}

/// The policy that keeps the runs of a realm whose portal hides the compute page.
pub const KEPT_RUNS: FeatureMode = FeatureMode::Scoped {
    default: true,
    groups: BTreeMap::new(),
};

pub fn hides_compute(config: &RealmConfigDocument) -> bool {
    config.portal_features.get("compute") == Some(&false)
}

/// The accounts that were switched off for this node. Contradicting changes left one active in the
/// old release. Of an account in the shard of others the node may know nothing, so `off` counts.
fn off_before(
    node: &NodePart,
    off: &BTreeSet<UserId>,
    config: &RealmConfigDocument,
) -> Result<BTreeSet<UserId>, DecisionError> {
    let mut before = BTreeSet::new();
    for state in &node.states {
        if let AdminDocumentTarget::User { user_id } = state.target
            && (state.materialized_user_attributes()).contains_key(DEACTIVATED_ATTRIBUTE)
        {
            before.insert(user_id);
        }
    }
    for user_id in off {
        let user_id = *user_id;
        let target = AdminDocumentTarget::User { user_id };
        let is_known = node.states.iter().any(|state| state.target == target);
        if !is_known && !holds(config, &DocumentTarget::User { user_id }, node.node_id)? {
            before.insert(user_id);
        }
    }
    Ok(before)
}

/// The change that keeps an administrator for a group that has none after the joining, where accounts
/// that are `off` and `denied` memberships do not count: the last one would stay by itself. Refuses
/// this for the realm itself. Beside each node stand the accounts that were off there.
fn lost_administrator<'a>(
    joined: &AdminDocumentState,
    (off, denied): (&BTreeSet<UserId>, &BTreeSet<(RoleId, UserId)>),
    nodes: impl Iterator<Item = (&'a NodePart, &'a BTreeSet<UserId>)>,
) -> Result<Option<AdminDocumentOperation>, DecisionError> {
    let administrators = |values: Values, off: &BTreeSet<UserId>| -> Vec<(RoleId, UserId)> {
        let live = values.iter().filter(|(_, value)| value.is_some());
        let assigned = live.filter_map(|(path, _)| assignment(path));
        let of_role = assigned.filter(|(role_id, user_id)| {
            joined.administrator_role(*role_id, None) && !off.contains(user_id)
        });
        of_role.collect()
    };
    let mut earlier = Vec::new();
    for (node, before) in nodes {
        for state in node
            .states
            .iter()
            .filter(|state| state.target == joined.target)
        {
            for (role_id, user_id) in administrators(old_values(state), before) {
                let path = group_user_path(&role_id, &user_id);
                let since = state.user_subject_ids.get(&path);
                let since = since.map(|version| version.dot.event_id);
                earlier.push((since, role_id, user_id));
            }
        }
    }
    let now = administrators(new_values(joined, joined), off);
    let is_lost = joined.group_deletion().is_none() && now.iter().all(|held| denied.contains(held));
    let Some((_, first, _)) = earlier.first().copied().filter(|_| is_lost) else {
        return Ok(None);
    };
    let counts =
        |role_id, user_id| !off.contains(&user_id) && !denied.contains(&(role_id, user_id));
    earlier.retain(|(_, role_id, user_id)| counts(*role_id, *user_id));
    let owner = joined.materialized_group_owner();
    if earlier.is_empty() {
        // Nobody is left who had the role, so only the owner can take it over.
        let owner = owner.filter(|owner| counts(first, *owner));
        earlier.extend(owner.map(|owner| (None, first, owner)));
    }
    let last = earlier
        .into_iter()
        .max_by_key(|(since, role_id, user_id)| (Some(*user_id) == owner, *since, *role_id));
    match (last, &joined.target) {
        (Some((_, role_id, user_id)), AdminDocumentTarget::Group { .. }) => {
            Ok(Some(AdminDocumentOperation::GroupAssignmentAdded {
                role_id,
                user_id,
            }))
        }
        // Nobody could take the role over, so the group stays as it is.
        (None, AdminDocumentTarget::Group { .. }) => Ok(None),
        _ => Err(refused(format!(
            "{} would have no administrator with an active account, since its nodes do not agree on \
             one. Nothing was decided. Put the old release back on all nodes, as \
             `before-migration/way-back.txt` describes. There, on each node, let one of its \
             administrators make the same person administrator, until every node lists that person. \
             Then stop all nodes and migrate them again",
            document_name(joined)
        ))),
    }
}

/// The settings of the realm, if `state` is their document.
pub fn whole_config(state: &AdminDocumentState) -> Option<RealmConfigDocument> {
    let AdminDocumentTarget::RealmConfig { realm_id } = state.target else {
        return None;
    };
    let event = StateEvent {
        event_id: Ulid::nil(),
        realm_id,
        cut: CUT,
        state: state.clone(),
    };
    match event.document(0) {
        Ok(StatedDocument::Config(config)) => Some(*config),
        _ => None,
    }
}

#[cfg(test)]
#[path = "decide_tests.rs"]
mod tests;
