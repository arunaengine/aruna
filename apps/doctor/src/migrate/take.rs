//! Writes the documents that a realm decided on into one of its nodes, before any of them starts.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::decide::{RealmCut, whole_config};
use super::export::NodeStates;
use super::join::holds;
use crate::error::CliError;
use crate::merge::refused;
use crate::repair::node_layout::open_stopped;
use aruna_core::document::DocumentOutboxEvent;
use aruna_core::document_apply::stated::DecidedPlan;
use aruna_core::federation::Signed;
use aruna_core::keyspaces::NODE_STATE_KEYSPACE;
use aruna_core::persistence::{CACHE_BYTES, FjallPersistPolicy, SLOW_CALL};
use aruna_core::row_plan::PlanOperation;
use aruna_core::state_event::StateEvent;
use aruna_core::structs::identity::node_layout::MIGRATION_ROW;
use aruna_core::structs::placement::record::PlacementRef;
use aruna_core::types::Key;
use aruna_ops_identity::sync::outbox::record::{new_identified_record, outbox_write_entry};
use aruna_runner::driver::{DriverContext, drive};
use aruna_storage::storage::worker::FjallStorage;
use commonstorage::OpenOptions;
use commonstorage::backup::BackupError;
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
    let node = NodeStates::read(&database)?;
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
        Some((_, sum)) if *sum != node.sum()? => {
            return Err(refused(
                "this node changed after its export, so the realm has to decide again".to_string(),
            ));
        }
        Some(_) => {}
    }
    let events = held_events(&cut, &node)?;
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
    let plan = DecidedPlan {
        writes: writes.collect::<Result<_, BackupError>>()?,
        deletes: vec![(NODE_STATE_KEYSPACE, Key::from(MIGRATION_ROW))],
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
    written.map_err(|error| refused(format!("nothing was written: {error}")))?;
    Ok(events.len())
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
mod tests;
