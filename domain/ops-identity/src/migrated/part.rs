//! Writes what a stopped node holds of the documents that its realm decides over together.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::admin_events::OpenChange;
use super::registers::{REGISTER_SPACES, RegisterWrite};
use super::release::Release;
use super::rows::{RowError, decode};
use crate::bundle::{check_target_path, node_id};
use crate::error::CliError;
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
use aruna_core::reducer::{AdminDocumentState, decode_reducer_state};
use aruna_core::storage_entries::reducer_state_key;
use aruna_core::structs::execution::notification_watch::parse_watch_key;
use aruna_core::structs::identity::auth::Role;
use aruna_core::structs::identity::group::GroupAuthorizationDocument;
use aruna_core::structs::identity::node_layout::{MIGRATION_ROW, SOURCE_ROW};
use aruna_core::structs::identity::realm::{RealmAuthorizationDocument, RealmId};
use aruna_core::sync_checks::check_vault_record;
use aruna_core::types::GroupId;
use aruna_core::user::id::UserId;
use commonstorage::backup::BackupError;
use commonstorage::{Database, OpenOptions, Readable};
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::io::Write;
use std::path::{Path, PathBuf};
use ulid::Ulid;

/// The first bytes of a file with the states of one node.
const STATES_FORM: &[u8] = b"aruna-node-states-v1\n";
/// The first bytes of a file that names its release and also holds writes of secrets and settings.
const LATER_FORM: &[u8] = b"aruna-node-states-v2\n";
/// The bytes of the checksum at the end of a file.
const SUM_BYTES: usize = blake3::OUT_LEN;

/// One `realm export` invocation.
#[derive(Clone, Debug)]
pub struct ExportRequest {
    /// Folder of the stopped node after its migration.
    pub database_path: PathBuf,
    /// The new file for `realm decide`.
    pub output: PathBuf,
}

/// What one node holds of the config, the rights, the groups, the users and the published buckets.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub(super) struct NodeStates {
    pub(super) realm_id: RealmId,
    pub(super) node_id: NodeId,
    pub(super) states: Vec<AdminDocumentState>,
    /// The roles as stored beside the states, which can know a role by its id alone.
    pub(super) roles: Vec<(AdminDocumentTarget, Vec<Role>)>,
    /// Changes that did not reach every node.
    pub(super) open_changes: Vec<OpenChange>,
    /// The saves of vaults that nobody needs any more, as this node proves.
    pub(super) replaced_saves: Vec<DocumentTarget>,
}

pub async fn export_states(request: ExportRequest) -> Result<(), CliError> {
    let output = request.output.display().to_string();
    let run = move || export(&request);
    let NodeFile { states, .. } = tokio::task::spawn_blocking(run).await??;
    println!(
        "{output} holds {} documents of node {}. It holds personal data and sealed secrets, so keep \
         it as safe as the node itself. `realm decide` reads the files of all nodes of the realm.",
        states.states.len(),
        states.node_id
    );
    Ok(())
}

fn export(request: &ExportRequest) -> Result<NodeFile, BackupError> {
    check_target_path(&[&request.database_path], &request.output)?;
    let options = OpenOptions::new().read_only(true);
    let file = NodeFile::read(&open_stopped(&request.database_path, options)?)?;
    file.write(&request.output)?;
    Ok(file)
}

/// The file of one node.
#[derive(Clone, Debug, PartialEq)]
pub(super) struct NodeFile {
    pub(super) states: NodeStates,
    /// Nothing for a node of the first release that `migrate` takes, which had no such writes.
    pub(super) later: Option<LaterFacts>,
}

/// What a node of a later release holds beyond that.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub(super) struct LaterFacts {
    pub(super) release: Release,
    /// All writes of secrets and notification settings.
    pub(super) writes: Vec<RegisterWrite>,
}

impl NodeFile {
    pub(super) fn read(node: &Database) -> Result<Self, BackupError> {
        let states = NodeStates::read(node)?;
        let get = |name: &str, key: &[u8]| -> Result<Option<Vec<u8>>, BackupError> {
            let rows = node.existing_keyspace(name)?;
            let row = rows
                .map(|rows| node.snapshot().get(&rows, key))
                .transpose()?;
            Ok(row.flatten().map(|row| row.to_vec()))
        };
        let release = Release::noted(get(NODE_STATE_KEYSPACE, SOURCE_ROW)?.as_deref())?;
        if release == Release::Alpha159 {
            let later = None;
            return Ok(Self { states, later });
        }
        let mut writes = Vec::new();
        for space in REGISTER_SPACES {
            for (_, value) in rows_of(node, space)? {
                let revision = |key: &[u8]| get(SYNC_REVISION_KEYSPACE, key);
                let write = RegisterWrite::read(states.realm_id, (space, &value), revision);
                writes.push(write.map_err(unreadable)?);
            }
        }
        let later = Some(LaterFacts { release, writes });
        Ok(Self { states, later })
    }

    pub(super) fn write(&self, path: &Path) -> Result<(), BackupError> {
        match &self.later {
            Some(later) => write_checked(path, LATER_FORM, &(&self.states, later)),
            None => self.states.write(path),
        }
    }

    pub(super) fn open(path: &Path) -> Result<Self, BackupError> {
        if !std::fs::read(path)?.starts_with(LATER_FORM) {
            let (states, later) = (NodeStates::open(path)?, None);
            return Ok(Self { states, later });
        }
        let (states, later): (_, LaterFacts) = read_checked(path, LATER_FORM)?;
        let later = Some(later);
        Ok(Self { states, later })
    }

    /// Names all that this node held, so that `realm take` sees whether it still holds the same.
    pub(super) fn sum(&self) -> Result<[u8; 32], BackupError> {
        let Some(later) = &self.later else {
            return self.states.sum();
        };
        let bytes = postcard::to_allocvec(&(&self.states, later)).map_err(std::io::Error::other)?;
        Ok(*blake3::hash(&bytes).as_bytes())
    }
}

impl NodeStates {
    /// Reads a node that waits for the decision of its realm, and refuses any other one.
    pub(super) fn read(node: &Database) -> Result<Self, BackupError> {
        let state =
            node_state(node)?.ok_or_else(|| refused("the node has no realm".to_string()))?;
        let rows = |name| rows_of(node, name);
        let mut open = rows(NODE_STATE_KEYSPACE)?.into_iter();
        let Some((_, open)) = open.find(|(key, _)| key == MIGRATION_ROW) else {
            return Err(refused(
                "this node does not wait for a decision of its realm".to_string(),
            ));
        };
        let node_id = NodeId::from_bytes(&node_id(node)?).map_err(std::io::Error::other)?;
        let mut states = Vec::new();
        for (_, value) in rows(DOCUMENT_STATE_KEYSPACE)? {
            states.push(decode_reducer_state(&value).map_err(unreadable)?);
        }
        let mut roles = Vec::new();
        for (key, value) in rows(AUTH_KEYSPACE)? {
            roles.push(stored_roles(&key, &value).map_err(unreadable)?);
        }
        let node = Self {
            realm_id: state.realm_id,
            node_id,
            states,
            roles,
            open_changes: serde_json::from_slice(&open).map_err(std::io::Error::from)?,
            replaced_saves: replaced_saves(node, state.realm_id)?,
        };
        let mut documents: Vec<_> = (node.roles.iter())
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
        node.check_whole(&documents)?;
        Ok(node)
    }

    pub(super) fn write(&self, path: &Path) -> Result<(), BackupError> {
        write_checked(path, STATES_FORM, self)
    }

    pub(super) fn open(path: &Path) -> Result<Self, BackupError> {
        read_checked(path, STATES_FORM)
    }

    /// Names all that this node held, so that `realm take` sees whether it still holds the same.
    pub(super) fn sum(&self) -> Result<[u8; 32], BackupError> {
        let bytes = postcard::to_allocvec(self).map_err(std::io::Error::other)?;
        Ok(*blake3::hash(&bytes).as_bytes())
    }

    /// A document without a written state could not be decided, and nobody would see that.
    fn check_whole(&self, documents: &[AdminDocumentTarget]) -> Result<(), BackupError> {
        let states = self.states.iter().filter(|state| !state.unwritten());
        let states = states.map(|state| reducer_state_key(&state.target));
        let states: std::collections::BTreeSet<_> = states.collect();
        let bare = |target: &&AdminDocumentTarget| !states.contains(&reducer_state_key(target));
        match documents.iter().find(bare) {
            Some(target) => Err(refused(format!("{target:?} has no recorded state"))),
            None => Ok(()),
        }
    }
}

/// Writes `value` into the new file `path`, with a checksum at its end.
pub(super) fn write_checked<T: Serialize>(
    path: &Path,
    form: &[u8],
    value: &T,
) -> Result<(), BackupError> {
    let mut bytes = form.to_vec();
    bytes.extend(postcard::to_allocvec(value).map_err(std::io::Error::other)?);
    let sum = blake3::hash(&bytes);
    bytes.extend_from_slice(sum.as_bytes());
    let mut options = std::fs::OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    std::os::unix::fs::OpenOptionsExt::mode(&mut options, 0o600);
    let mut file = options.open(path).map_err(|error| match error.kind() {
        std::io::ErrorKind::AlreadyExists => refused(format!(
            "{} exists already; name a new file",
            path.display()
        )),
        _ => error.into(),
    })?;
    file.write_all(&bytes)?;
    Ok(file.sync_all()?)
}

/// Reads what [`write_checked`] wrote in the same form.
pub(super) fn read_checked<T: DeserializeOwned>(
    path: &Path,
    form: &[u8],
) -> Result<T, BackupError> {
    let bytes = std::fs::read(path)?;
    let broken = |reason: &str| refused(format!("{}: {reason}", path.display()));
    let (body, sum) =
        (bytes.split_last_chunk::<SUM_BYTES>()).ok_or_else(|| broken("the file is too short"))?;
    let value = body
        .strip_prefix(form)
        .ok_or_else(|| broken("this is not the kind of file that is needed here"))?;
    if blake3::hash(body) != blake3::Hash::from_bytes(*sum) {
        return Err(broken(
            "the checksum is wrong, so the file was changed or cut off",
        ));
    }
    decode(value).map_err(|error| broken(&error.to_string()))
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

type Row = (Vec<u8>, Vec<u8>);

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

#[cfg(test)]
#[path = "export_tests.rs"]
pub(super) mod tests;
