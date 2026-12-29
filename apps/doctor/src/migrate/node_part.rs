//! Reads from a migrated node what it brings to the first meeting with the others of its realm.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::first::federation::renewed_text;
use super::rows::{RowError, decode};
use crate::bundle::node_id;
use crate::migrate::refused;
use crate::repair::node_layout::open_stopped;
use crate::repair::node_state;
use aruna_core::admin_documents::AdminDocumentTarget;
use aruna_core::document::{DocumentOutboxEvent, DocumentOutboxRecord, DocumentTarget};
use aruna_core::id::NodeId;
use aruna_core::keyspaces::{
    AUTH_KEYSPACE, DOCUMENT_STATE_KEYSPACE, GROUP_KEYSPACE, NODE_STATE_KEYSPACE,
    REALM_CONFIG_KEYSPACE, SYNC_OUTBOX_KEYSPACE, SYNC_REVISION_KEYSPACE, USER_KEYSPACE,
    VAULT_RETIRED_KEYSPACE, VAULT_REVISION_KEYSPACE,
};
use aruna_core::reducer::paths::{CONFIG_COMPUTE_PATH, CONFIG_FEDERATION_PATH};
use aruna_core::reducer::{AdminDocumentState, decode_reducer_state};
use aruna_core::structs::execution::notification_watch::parse_watch_key;
use aruna_core::structs::identity::auth::Role;
use aruna_core::structs::identity::group::GroupAuthorizationDocument;
use aruna_core::structs::identity::node_layout::{MIGRATION_ROW, MigratedValue};
use aruna_core::structs::identity::realm::{
    RealmAuthorizationDocument, RealmConfigDocument, RealmId,
};
use aruna_core::structs::placement::compute_config::RealmComputeConfig;
use aruna_core::sync_checks::check_vault_record;
use aruna_core::types::GroupId;
use aruna_core::user::id::UserId;
use aruna_ops_identity::migrated::decide::{Decision, joined_config};
use aruna_ops_identity::migrated::meet::{gone_nodes, gone_row};
use aruna_ops_identity::migrated::part::{NodePart, OpenChange};
use aruna_ops_identity::migrated::registers::{REGISTER_SPACES, RegisterWrite};
use commonstorage::backup::BackupError;
use commonstorage::{Database, Durability, KeyspaceOptions, OpenOptions, Readable};
use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;
use ulid::Ulid;

type Row = (Vec<u8>, Vec<u8>);

/// Stores the part of the migrated `node`, which does not serve before its realm has decided, and
/// the nodes that are `gone` for good. `is_first` tells whether it comes from the first release that
/// `migrate` takes. Answers what would stop the realm if the other nodes know nothing more.
pub(super) fn store_part(
    node: &Database,
    open_changes: Vec<OpenChange>,
    gone: &BTreeSet<NodeId>,
    is_first: bool,
) -> Result<Option<String>, BackupError> {
    // A node that never joined a realm has nothing to decide.
    if node_state(node)?.is_none() {
        return Ok(None);
    }
    let part = read_part(node, open_changes, is_first)?;
    let bytes = part.to_bytes().map_err(std::io::Error::other)?;
    let rows = node.keyspace(NODE_STATE_KEYSPACE, KeyspaceOptions::default())?;
    for (key, page) in MigratedValue::Part.pages(&bytes) {
        rows.insert(key, page)?;
    }
    rows.insert(MIGRATION_ROW, gone_row(gone))?;
    let config = joined_config(std::slice::from_ref(&part)).map_err(std::io::Error::other)?;
    let others = other_nodes(&config, part.node_id)?;
    let own_id = part.node_id;
    let Err(error) = Decision::of(&[part], &others, own_id, &mut Ulid::generate) else {
        return Ok(None);
    };
    match others.is_subset(gone) {
        true => Err(refused(error.to_string())),
        false => Ok(Some(error.to_string())),
    }
}

/// Adds `gone` to the nodes that the migrated node in `main` leaves out, unless its realm has decided
/// already.
pub(super) fn leave_out(main: &Path, gone: &BTreeSet<NodeId>) -> Result<(), BackupError> {
    let node = open_stopped(main, OpenOptions::new())?;
    let rows = node.keyspace(NODE_STATE_KEYSPACE, KeyspaceOptions::default())?;
    let Some(row) = rows.get(MIGRATION_ROW)? else {
        return Err(refused(
            "this node does not wait for others any more, so it leaves nobody out".to_string(),
        ));
    };
    let node_id = NodeId::from_bytes(&node_id(&node)?).map_err(std::io::Error::other)?;
    check_gone(node_id, gone)?;
    let mut all = gone_nodes(&row).map_err(std::io::Error::other)?;
    all.extend(gone);
    rows.insert(MIGRATION_ROW, gone_row(&all))?;
    node.sync(Durability::SyncAll)?;
    Ok(())
}

/// Refuses to leave out the node itself. Any other name can be right, since the settings of this node
/// may lack a server that others know, and a wrong one is never asked.
pub(super) fn check_gone(own: NodeId, gone: &BTreeSet<NodeId>) -> Result<(), BackupError> {
    match gone.contains(&own) {
        false => Ok(()),
        true => Err(refused(format!("{own} is this node itself"))),
    }
}

fn other_nodes(config: &RealmConfigDocument, own: NodeId) -> Result<BTreeSet<NodeId>, BackupError> {
    let nodes = config
        .sync_eligible_nodes()
        .map_err(std::io::Error::other)?;
    Ok(nodes.into_iter().filter(|node| *node != own).collect())
}

fn read_part(
    node: &Database,
    open_changes: Vec<OpenChange>,
    is_first: bool,
) -> Result<NodePart, BackupError> {
    let state = node_state(node)?.ok_or_else(|| refused("the node has no realm".to_string()))?;
    let rows = |name| rows_of(node, name);
    let node_id = NodeId::from_bytes(&node_id(node)?).map_err(std::io::Error::other)?;
    let mut states = Vec::new();
    for (_, value) in rows(DOCUMENT_STATE_KEYSPACE)? {
        let mut state = decode_reducer_state(&value).map_err(unreadable)?;
        renew_settings(&mut state, CONFIG_FEDERATION_PATH, renewed_text);
        renew_settings(&mut state, CONFIG_COMPUTE_PATH, compute_text);
        states.push(state);
    }
    let mut roles = Vec::new();
    for (key, value) in rows(AUTH_KEYSPACE)? {
        roles.push(stored_roles(&key, &value).map_err(unreadable)?);
    }
    let part = NodePart {
        realm_id: state.realm_id,
        node_id,
        states,
        roles,
        open_changes,
        replaced_saves: replaced_saves(node, state.realm_id)?,
        writes: (!is_first)
            .then(|| read_writes(node, state.realm_id))
            .transpose()?,
    };
    let mut documents: Vec<_> = (part.roles.iter())
        .map(|(target, _)| target.clone())
        .collect();
    for (key, _) in rows(REALM_CONFIG_KEYSPACE)? {
        let realm_id = RealmId::from_bytes(key.as_slice().try_into().map_err(unreadable)?);
        documents.push(AdminDocumentTarget::RealmConfig { realm_id });
    }
    for (key, _) in rows(GROUP_KEYSPACE)? {
        let group_id = Ulid::from_bytes(key.as_slice().try_into().map_err(unreadable)?);
        documents.push(AdminDocumentTarget::Group { group_id });
    }
    for (key, _) in rows(USER_KEYSPACE)? {
        let user_id = UserId::from_storage_key(&key).map_err(unreadable)?;
        documents.push(AdminDocumentTarget::User { user_id });
    }
    part.check_whole(&documents)
        .map_err(std::io::Error::other)?;
    Ok(part)
}

/// The realm settings are built from the shared state alone, which drops a text it cannot read. So
/// `renew` gives the texts at `path` the present form.
fn renew_settings(state: &mut AdminDocumentState, path: &str, renew: fn(&str) -> Option<String>) {
    let set = state.user_subject_ids.get_mut(path);
    let open = state.conflicts.get_mut(path);
    let open = open.into_iter().flat_map(|conflict| &mut conflict.values);
    let texts = (set.into_iter().map(|version| &mut version.value))
        .chain(open.map(|version| &mut version.value));
    for text in texts.flatten() {
        if let Some(renewed) = renew(text) {
            *text = renewed;
        }
    }
/// Compute settings from before 8 September 2026 lack one or two waiting times, which get their
/// defaults. `None` for a text that needs no change.
fn compute_text(text: &str) -> Option<String> {
    if serde_json::from_str::<RealmComputeConfig>(text).is_ok() {
        return None;
    }
    let mut whole = serde_json::to_value(RealmComputeConfig::default()).ok()?;
    let stored = serde_json::from_str::<serde_json::Map<_, _>>(text).ok()?;
    whole.as_object_mut()?.extend(stored);
    let settings: RealmComputeConfig = serde_json::from_value(whole).ok()?;
    serde_json::to_string(&settings).ok()
}

}

fn read_writes(node: &Database, realm_id: RealmId) -> Result<Vec<RegisterWrite>, BackupError> {
    let revisions = node.existing_keyspace(SYNC_REVISION_KEYSPACE)?;
    let mut writes = Vec::new();
    for space in REGISTER_SPACES {
        for (_, value) in rows_of(node, space)? {
            let revision = |key: &[u8]| -> Result<Option<Vec<u8>>, RowError> {
                let row = revisions
                    .as_ref()
                    .map(|rows| node.snapshot().get(rows, key));
                let row = row.transpose().map_err(BackupError::from)?;
                Ok(row.flatten().map(|row| row.to_vec()))
            };
            let write = RegisterWrite::read(realm_id, (space, &value), revision);
            writes.push(write.map_err(unreadable)?);
        }
    }
    Ok(writes)
}

/// The saves of vaults that were replaced on this node, if it announces a valid later save or the
/// deletion of the same vault. Otherwise the replaced save may be the last one that anybody has.
/// Refuses a node that lost a save which it announces, since nobody can tell what that one replaced.
fn replaced_saves(node: &Database, realm_id: RealmId) -> Result<Vec<DocumentTarget>, BackupError> {
    let (read, mut latest) = (node.snapshot(), BTreeMap::new());
    let saves = node.existing_keyspace(VAULT_REVISION_KEYSPACE)?;
    let outbox = node.existing_keyspace(SYNC_OUTBOX_KEYSPACE)?;
    for row in outbox.iter().flat_map(|rows| read.iter(rows)) {
        let (_, value) = row.into_inner()?;
        let record: DocumentOutboxRecord = decode(&value).map_err(unreadable)?;
        if let DocumentOutboxEvent::Upsert { bytes, change } = &record.event
            && let Ok(Some(save)) = check_vault_record(&record.target, bytes, change, realm_id)
        {
            let stored = saves
                .as_ref()
                .map(|saves| read.get(saves, record.target.storage_key()));
            if stored.transpose()?.flatten().as_deref() != Some(&bytes[..]) {
                return Err(refused(format!(
                    "the folder of this node is damaged: it announces the save {} of the vault of \
                     user {}, but does not hold that save as announced",
                    save.revision_id, save.user_id
                )));
            }
            let last = latest.entry(save.user_id).or_insert(save.revision_id);
            *last = save.revision_id.max(*last);
        }
    }
    let mut replaced = Vec::new();
    for (key, _) in rows_of(node, VAULT_RETIRED_KEYSPACE)? {
        let (user_id, revision_id) = parse_watch_key(&key).map_err(unreadable)?;
        if latest.get(&user_id).is_some_and(|last| *last > revision_id) {
            replaced.push(DocumentTarget::VaultRevision {
                realm_id,
                user_id,
                revision_id,
            });
        }
    }
    Ok(replaced)
}

fn rows_of(node: &Database, name: &str) -> Result<Vec<Row>, BackupError> {
    let Some(rows) = node.existing_keyspace(name)? else {
        return Ok(Vec::new());
    };
    let read = node.snapshot();
    let mut found = Vec::new();
    for entry in read.iter(&rows) {
        let (key, value) = entry.into_inner()?;
        found.push((key.to_vec(), value.to_vec()));
    }
    Ok(found)
}

/// The document of rights stored under `key`, with its roles. A realm has a longer id than a group.
fn stored_roles(key: &[u8], value: &[u8]) -> Result<(AdminDocumentTarget, Vec<Role>), RowError> {
    let (target, roles) = match <[u8; 16]>::try_from(key) {
        Ok(group_id) => {
            let group_id: GroupId = Ulid::from_bytes(group_id);
            let stored: GroupAuthorizationDocument = decode(value)?;
            (AdminDocumentTarget::Group { group_id }, stored.roles)
        }
        Err(_) => {
            let stored: RealmAuthorizationDocument = decode(value)?;
            let realm_id = stored.realm_id;
            (AdminDocumentTarget::Realm { realm_id }, stored.roles)
        }
    };
    let mut roles: Vec<Role> = roles.into_values().collect();
    roles.sort_by_key(|role| role.role_id);
    Ok((target, roles))
}

fn unreadable(error: impl std::fmt::Display) -> BackupError {
    refused(format!("a row cannot be read: {error}"))
}
