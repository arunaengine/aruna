//! Writes the documents that a realm decided on into one of its nodes, before any of them starts.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::decide::{RealmCut, whole_config};
use super::export::{NodeFile, NodeStates};
use super::join::holds;
use super::rows::decode;
use crate::error::CliError;
use crate::migrate::refused;
use crate::repair::node_layout::open_stopped;
use aruna_core::document::{
    DocumentOutboxEvent, DocumentOutboxRecord, DocumentTarget, ShardManifestEntry,
};
use aruna_core::document_apply::stated::DecidedPlan;
use aruna_core::federation::Signed;
use aruna_core::keyspaces::{
    NODE_STATE_KEYSPACE, SHARD_MANIFEST_KEYSPACE, SYNC_OUTBOX_KEYSPACE, VAULT_RETIRED_KEYSPACE,
    VAULT_REVISION_KEYSPACE,
};
use aruna_core::persistence::{CACHE_BYTES, FjallPersistPolicy, SLOW_CALL};
use aruna_core::row_plan::PlanOperation;
use aruna_core::state_event::StateEvent;
use aruna_core::structs::identity::node_layout::MIGRATION_ROW;
use aruna_core::structs::identity::user::vault::VaultRevision;
use aruna_core::structs::placement::record::PlacementRef;
use aruna_core::types::{Key, KeySpace, Value};
use aruna_ops_identity::sync::outbox::record::{new_identified_record, outbox_write_entry};
use aruna_runner::driver::{DriverContext, drive};
use aruna_storage::storage::worker::FjallStorage;
use commonstorage::backup::BackupError;
use commonstorage::{Database, OpenOptions, Readable};
use std::collections::HashSet;
use std::path::PathBuf;
use ulid::Ulid;

/// One `realm take` invocation.
#[derive(Clone, Debug)]
pub struct TakeRequest {
    /// Folder of the stopped node after its export.
    pub database_path: PathBuf,
    /// What `realm decide` wrote.
    pub cut: PathBuf,
}

pub async fn take_decision(request: TakeRequest) -> Result<(), CliError> {
    let documents = take(&request).await?;
    println!(
        "The node holds the {documents} documents its realm decided on and announces them once it \
         starts. Start it only after every node of the realm has taken the decision."
    );
    Ok(())
}

/// Answers how many documents it wrote. All rows change in one transaction, so a stopped run
/// leaves the node as it was.
async fn take(request: &TakeRequest) -> Result<usize, BackupError> {
    let cut = RealmCut::open(&request.cut)?;
    let folder = &request.database_path;
    let database = open_stopped(folder, OpenOptions::new().read_only(true))?;
    let file = NodeFile::read(&database)?;
    let node = &file.states;
    let mut deletes = replaced_rows(&database, &cut.replaced_saves)?;
    deletes.push((NODE_STATE_KEYSPACE, Key::from(MIGRATION_ROW)));
    let kind = database.kind();
    drop(database);
    if node.realm_id != cut.realm_id {
        return Err(refused("the decision is of another realm".to_string()));
    }
    let part = cut
        .nodes
        .iter()
        .find(|(node_id, _)| *node_id == node.node_id);
    match part {
        None => return Err(refused("this node had no part in the decision".to_string())),
        Some((_, sum)) if *sum != file.sum()? => {
            return Err(refused(
                "this node changed after its export, so the realm has to decide again".to_string(),
            ));
        }
        Some(_) => {}
    }
    let events = held_events(&cut, node)?;
    let writes = (events.iter()).map(|event| {
        // The node looks for its peers and the shard when it publishes the event.
        let record = new_identified_record(
            Ulid::generate(),
            node.node_id,
            event.payload.sync_target(),
            Vec::new(),
            DocumentOutboxEvent::AdminState {
                state: Box::new(event.clone()),
            },
            PlacementRef::NIL,
            false,
        );
        outbox_write_entry(&record).map_err(|error| std::io::Error::other(error).into())
    });
    let mut writes = writes.collect::<Result<Vec<_>, BackupError>>()?;
    let saves = deletes
        .iter()
        .filter(|(space, _)| *space == VAULT_REVISION_KEYSPACE);
    let marks = saves.map(|(_, save)| (VAULT_RETIRED_KEYSPACE, save.clone(), Value::from(&[][..])));
    writes.extend(marks);
    let plan = DecidedPlan {
        writes,
        deletes,
        realm_id: cut.realm_id,
        events: events.clone(),
    };
    let path = folder.to_string_lossy();
    let policy = FjallPersistPolicy::SyncAll;
    let storage = FjallStorage::open_database(kind, &path, policy, CACHE_BYTES, SLOW_CALL);
    let storage = storage.map_err(std::io::Error::other)?;
    let context = DriverContext::storage_and_tasks(storage.clone());
    let written = drive(PlanOperation::new(plan), &context).await;
    drop(context);
    storage.close().await;
    written.map_err(|error| {
        refused(format!(
            "it is not sure that the decision was written, so take it again: {error}"
        ))
    })?;
    Ok(events.len())
}

/// The rows of the replaced `saves` that this node still has, with their announcements. It missed
/// the next save, and would bring back what the user deleted since.
fn replaced_rows(
    node: &Database,
    saves: &[DocumentTarget],
) -> Result<Vec<(KeySpace, Key)>, BackupError> {
    let saves: HashSet<_> = saves.iter().collect();
    let mut found = Vec::new();
    for space in [
        VAULT_REVISION_KEYSPACE,
        SHARD_MANIFEST_KEYSPACE,
        SYNC_OUTBOX_KEYSPACE,
    ] {
        let Some(rows) = node.existing_keyspace(space)? else {
            continue;
        };
        for row in node.snapshot().iter(&rows) {
            let (key, value) = row.into_inner()?;
            let target = match space {
                VAULT_REVISION_KEYSPACE => decode::<VaultRevision>(&value).map(|row| row.target()),
                SHARD_MANIFEST_KEYSPACE => {
                    decode::<ShardManifestEntry>(&value).map(|row| row.target)
                }
                _ => decode::<DocumentOutboxRecord>(&value).map(|row| row.target),
            };
            if saves.contains(&target.map_err(std::io::Error::other)?) {
                found.push((space, Key::from(&key[..])));
            }
        }
    }
    Ok(found)
}

/// The decided documents that this node keeps: those of the whole realm and of its own shards.
fn held_events(cut: &RealmCut, node: &NodeStates) -> Result<Vec<Signed<StateEvent>>, BackupError> {
    let states = cut.events.iter().map(|event| &event.payload.state);
    let config = { states }.find_map(whole_config);
    let config = config.ok_or_else(|| refused("the decision holds no settings".to_string()))?;
    let mut held = Vec::new();
    for event in &cut.events {
        if holds(&config, &event.payload.sync_target(), node.node_id)? {
            held.push(event.clone());
        }
    }
    Ok(held)
}

#[cfg(test)]
#[path = "take_tests.rs"]
pub(super) mod tests;
