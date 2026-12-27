//! Decides over the documents of a realm from what all its nodes hold, and signs the result.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::export::{NodeFile, NodeStates, read_checked, write_checked};
use super::join::{Differences, Values, assignment, document_name, holds, new_values, old_values};
use super::registers::{check_agreed, writer_view};
use super::release::Release;
use crate::bundle::{check_target_path, node_id};
use crate::error::CliError;
use crate::migrate::refused;
use crate::repair::node_layout::open_stopped;
use crate::repair::node_state;
use aruna_core::admin_documents::{
    AdminDocumentOperation, AdminDocumentTarget, AdminRoleDefinition,
};
use aruna_core::document::DocumentTarget;
use aruna_core::federation::Signed;
use aruna_core::id::NodeId;
use aruna_core::id_mint::NewEvent;
use aruna_core::reducer::AdminDocumentState;
use aruna_core::state_event::{StateEvent, StatedDocument};
use aruna_core::storage_entries::reducer_state_key;
use aruna_core::structs::identity::auth::{Actor, NodeCapabilities, Role};
use aruna_core::structs::identity::features::{Feature, FeatureMode};
use aruna_core::structs::identity::node_state::PersistedNodeIdentity;
use aruna_core::structs::identity::realm::{RealmConfigDocument, RealmId};
use aruna_core::structs::identity::user::User;
use aruna_core::types::Key;
use aruna_core::user::id::UserId;
use aruna_core::user::validation::DEACTIVATED_ATTRIBUTE;
use commonstorage::backup::BackupError;
use commonstorage::{Database, OpenOptions};
use ed25519_dalek::SigningKey;
use ed25519_dalek::pkcs8::DecodePrivateKey;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use ulid::Ulid;

/// The first bytes of a file with the decided documents of a realm.
const CUT_FORM: &[u8] = b"aruna-realm-cut-v1\n";
/// How often this realm left its earlier events behind.
const CUT: u64 = 1;

/// One `realm decide` invocation.
#[derive(Clone, Debug)]
pub struct DecideRequest {
    /// Folder of the stopped management node that decides.
    pub database_path: PathBuf,
    /// What `realm export` wrote on each node.
    pub files: Vec<PathBuf>,
    /// The new file for `realm take`.
    pub output: PathBuf,
    /// The code of the list of differences, once somebody has agreed to it.
    pub confirm: Option<String>,
}

/// The decided documents of a realm, for each of its nodes.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub(super) struct RealmCut {
    pub(super) realm_id: RealmId,
    /// The nodes that had a part in it, each with the sum of the states it held.
    pub(super) nodes: Vec<(NodeId, [u8; 32])>,
    pub(super) events: Vec<Signed<StateEvent>>,
    /// The saves of vaults that nobody needs any more, as a holder of their shard proves.
    pub(super) replaced_saves: Vec<DocumentTarget>,
}

impl RealmCut {
    pub(super) fn open(path: &Path) -> Result<Self, BackupError> {
        read_checked(path, CUT_FORM)
    }

    pub(super) fn write(&self, path: &Path) -> Result<(), BackupError> {
        write_checked(path, CUT_FORM, self)
    }
}

/// The joined documents and what they change.
#[derive(Debug, PartialEq)]
struct Decision {
    states: Vec<AdminDocumentState>,
    differences: Differences,
}

pub async fn decide_realm(request: DecideRequest) -> Result<(), CliError> {
    let output = request.output.display().to_string();
    let run = move || decide(&request);
    let documents = tokio::task::spawn_blocking(run).await??;
    println!(
        "{output} holds {documents} documents, signed with the key of the realm. It holds personal \
         data and sealed secrets. Every node of the realm needs it for `realm take`."
    );
    Ok(())
}

/// Answers how many documents it signed. Without the right code it writes nothing.
fn decide(request: &DecideRequest) -> Result<usize, BackupError> {
    check_target_path(&[&request.database_path], &request.output)?;
    let database = open_stopped(&request.database_path, OpenOptions::new().read_only(true))?;
    let (key, decider) = realm_key(&database)?;
    let files = read_nodes(&request.files)?;
    let release = common_release(&files)?;
    let sum = |file: &NodeFile| Ok((file.states.node_id, file.sum()?));
    let members: Vec<_> = files.iter().map(sum).collect::<Result<_, BackupError>>()?;
    let nodes: Vec<NodeStates> = files.iter().map(|file| file.states.clone()).collect();
    let decision = Decision::of_release(&nodes, decider, release)?;
    check_writes(&files, &decision.states)?;
    let events = decision.sign(&key, nodes[0].realm_id)?;
    if !decision.differences.is_empty() {
        let list = decision.differences.to_string();
        print!("{list}");
        // It also names the files, since not all that they hold is in the list.
        let mut sums: Vec<_> = members.iter().map(|(_, sum)| *sum).collect();
        sums.sort_unstable();
        let code = blake3::hash(&[list.as_bytes(), sums.as_flattened()].concat());
        let code = code.to_hex()[..8].to_string();
        if request.confirm.as_ref() != Some(&code) {
            return Err(refused(format!(
                "nothing was written, since somebody has to agree to this list first. If it is \
                 right, run this command again with `--confirm {code}`. If an entry is wrong, \
                 either confirm, start the nodes and make that change once more as an ordinary one, \
                 or do not confirm and solve it on the old release first. For a right that must not \
                 come back even for a moment only the second way is safe"
            )));
        }
    }
    let cut = RealmCut {
        realm_id: nodes[0].realm_id,
        nodes: members,
        events,
        replaced_saves: proven_saves(&nodes, &decision.states)?,
    };
    cut.write(&request.output)?;
    Ok(cut.events.len())
}

/// The replaced saves of vaults. Only a node that holds their shard by the decided `states` can
/// publish the later save, so the word of another one counts for nothing.
fn proven_saves(
    nodes: &[NodeStates],
    states: &[AdminDocumentState],
) -> Result<Vec<DocumentTarget>, BackupError> {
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

/// The key of the realm and the id of the node that holds it.
pub(super) fn realm_key(node: &Database) -> Result<(NodeCapabilities, NodeId), BackupError> {
    let state = node_state(node)?.ok_or_else(|| refused("the node has no realm".to_string()))?;
    let PersistedNodeIdentity::Management { realm_private_pem } = &state.identity else {
        return Err(refused(
            "only a management node holds the key of the realm".to_string(),
        ));
    };
    let key = SigningKey::from_pkcs8_pem(realm_private_pem).map_err(std::io::Error::other)?;
    let key = NodeCapabilities::management_node(key).map_err(std::io::Error::other)?;
    let node_id = NodeId::from_bytes(&node_id(node)?).map_err(std::io::Error::other)?;
    Ok((key, node_id))
}

fn read_nodes(files: &[PathBuf]) -> Result<Vec<NodeFile>, BackupError> {
    let mut nodes = Vec::new();
    for file in files {
        nodes.push(NodeFile::open(file)?);
    }
    // The order of the files must not matter, not even for the code of the list.
    nodes.sort_by_key(|node| node.states.node_id);
    for pair in nodes.windows(2) {
        let pair = [&pair[0].states, &pair[1].states];
        if pair[0].realm_id != pair[1].realm_id {
            return Err(refused("the files are of different realms".to_string()));
        }
        if pair[0].node_id == pair[1].node_id {
            let node_id = pair[0].node_id;
            return Err(refused(format!("two files are of node {node_id}")));
        }
    }
    match nodes.is_empty() {
        true => Err(refused("no file was named".to_string())),
        false => Ok(nodes),
    }
}

/// The release that all nodes come from. Its rights and settings mean the same on each of them.
fn common_release(files: &[NodeFile]) -> Result<Release, BackupError> {
    let release = |file: &NodeFile| {
        let later = file.later.as_ref();
        later.map_or(Release::Alpha159, |later| later.release)
    };
    let first = files.first().map_or(Release::Alpha159, release);
    match files.iter().find(|file| release(file) != first) {
        None => Ok(first),
        Some(other) => Err(refused(format!(
            "node {} comes from release {} and node {} from release {}. Migrate each of them again \
             and name its release",
            files[0].states.node_id,
            first,
            other.states.node_id,
            release(other)
        ))),
    }
}

/// Refuses nodes that do not agree about secrets and notification settings.
fn check_writes(files: &[NodeFile], joined: &[AdminDocumentState]) -> Result<(), BackupError> {
    let view = |states: &[AdminDocumentState]| {
        let is_config = |state: &&AdminDocumentState| {
            matches!(state.target, AdminDocumentTarget::RealmConfig { .. })
        };
        states.iter().find(is_config).map(writer_view)
    };
    let servers = files.iter().filter_map(|file| {
        let writes = file.later.as_ref()?.writes.as_slice();
        let own = view(&file.states.states).unwrap_or_default();
        Some((file.states.node_id, own, writes))
    });
    let servers: Vec<_> = servers.collect();
    check_agreed(&servers, &view(joined).unwrap_or_default())
}

impl Decision {
    #[cfg(test)]
    fn new(nodes: &[NodeStates], decider: NodeId) -> Result<Self, BackupError> {
        Self::of_release(nodes, decider, Release::Alpha159)
    }

    /// Joins what the `nodes` of `release` hold, as a decision of the node `decider`.
    fn of_release(
        nodes: &[NodeStates],
        decider: NodeId,
        release: Release,
    ) -> Result<Self, BackupError> {
        if !nodes.iter().any(|node| node.node_id == decider) {
            return Err(refused("the file of this node is missing".to_string()));
        }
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
        check_nodes(&config, nodes)?;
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
            if release == Release::Alpha159 {
                keep_runs(state, decider, &mut differences.added)?;
            }
            differences.compare(&joined, state, nodes, &config)?;
            check_administrators(state, &off, nodes.iter().zip(&before))?;
        }
        differences.find_lost(&states, nodes);
        Ok(Self {
            states,
            differences,
        })
    }

    fn sign(
        &self,
        key: &NodeCapabilities,
        realm_id: RealmId,
    ) -> Result<Vec<Signed<StateEvent>>, BackupError> {
        let sign = |state: &AdminDocumentState| {
            let event = StateEvent {
                event_id: Ulid::generate(),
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

/// Refuses a decision without a node of the realm, since nobody would see what it lacks.
fn check_nodes(config: &RealmConfigDocument, nodes: &[NodeStates]) -> Result<(), BackupError> {
    let members = config.sync_eligible_nodes();
    let members: BTreeSet<_> = (members.map_err(std::io::Error::other)?)
        .into_iter()
        .collect();
    let nodes: BTreeSet<_> = nodes.iter().map(|node| node.node_id).collect();
    if let Some(node_id) = members.difference(&nodes).next() {
        return Err(refused(format!("the file of node {node_id} is missing")));
    }
    match nodes.difference(&members).next() {
        Some(node_id) => Err(refused(format!("node {node_id} is not in this realm"))),
        None => Ok(()),
    }
}

/// Gives a joined document what the old release left out, each time with a line about it.
fn complete(joined: &mut AdminDocumentState, nodes: &[NodeStates], added: &mut Vec<String>) {
    let roles = nodes.iter().flat_map(|node| &node.roles);
    let roles = roles.filter(|(target, _)| *target == joined.target);
    let roles: Vec<&Role> = roles.flat_map(|(_, roles)| roles).collect();
    for role in &roles {
        if joined.define_role(role) {
            let other = |other: &&Role| {
                other.role_id == role.role_id
                    && AdminRoleDefinition::from(*other) != AdminRoleDefinition::from(*role)
            };
            let differ = match roles.iter().any(other) {
                true => "; the nodes store different ones, and that of the first node counts",
                false => "",
            };
            let (document, name) = (document_name(joined), &role.name);
            added.push(format!(
                "{document}: the role {} ({name:?}) gets the definition stored beside it{differ}",
                role.role_id
            ));
        }
    }
}

/// Keeps the runs of a realm on whose portal hides the compute page, which this release would read
/// as a realm without runs.
fn keep_runs(
    joined: &mut AdminDocumentState,
    decider: NodeId,
    added: &mut Vec<String>,
) -> Result<(), BackupError> {
    let Some(config) = whole_config(joined) else {
        return Ok(());
    };
    if hides_compute(&config) && !config.features.contains_key(&Feature::Runs) {
        let mut features = config.features;
        features.insert(Feature::Runs, KEPT_RUNS);
        let actor = Actor {
            node_id: decider,
            user_id: UserId::nil(config.realm_id),
            realm_id: config.realm_id,
        };
        let op = AdminDocumentOperation::ConfigFeaturesSet { features };
        (joined.apply_operation(&actor, op, new_event())).map_err(std::io::Error::other)?;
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
pub(super) const KEPT_RUNS: FeatureMode = FeatureMode::Scoped {
    default: true,
    groups: BTreeMap::new(),
};

pub(super) fn hides_compute(config: &RealmConfigDocument) -> bool {
    config.portal_features.get("compute") == Some(&false)
}

fn new_event() -> NewEvent {
    NewEvent {
        id: Ulid::generate(),
        series: 0,
    }
}

/// The accounts that were switched off for this node. Contradicting changes left one active in the
/// old release. Of an account in the shard of others the node may know nothing, so `off` counts.
fn off_before(
    node: &NodeStates,
    off: &BTreeSet<UserId>,
    config: &RealmConfigDocument,
) -> Result<BTreeSet<UserId>, BackupError> {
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

/// Refuses a document that nobody could administer any more, where accounts that are `off` do not
/// count. Each node kept an administrator, but the old release did not note whom a removal took, so
/// none of them can stay by the joining. Beside each node stand the accounts that were off there.
fn check_administrators<'a>(
    joined: &AdminDocumentState,
    off: &BTreeSet<UserId>,
    mut nodes: impl Iterator<Item = (&'a NodeStates, &'a BTreeSet<UserId>)>,
) -> Result<(), BackupError> {
    let administered = |values: Values, off: &BTreeSet<UserId>| {
        let live = values.iter().filter(|(_, value)| value.is_some());
        let mut assigned = live.filter_map(|(path, _)| assignment(path));
        assigned.any(|(role_id, user_id)| {
            joined.administrator_role(role_id, None) && !off.contains(&user_id)
        })
    };
    let mut had_one = nodes.any(|(node, before)| {
        let mut held = node.states.iter();
        held.any(|state| state.target == joined.target && administered(old_values(state), before))
    });
    had_one &= joined.group_deletion().is_none();
    let lost = had_one && !administered(new_values(joined, joined), off);
    match lost {
        true => Err(refused(format!(
            "{} would have no administrator with an active account any more, since the nodes \
             removed or switched off different ones",
            document_name(joined)
        ))),
        false => Ok(()),
    }
}

/// The settings of the realm, if `state` is their document.
pub(super) fn whole_config(state: &AdminDocumentState) -> Option<RealmConfigDocument> {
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
pub(super) mod tests;
