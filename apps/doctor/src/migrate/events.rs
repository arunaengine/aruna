//! Writes the metadata events of the old node in their new form: a create under the id of its
//! document alone, and every other event with its size beside it.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::rows::{Fate, OldNode, RowError, Run, decode};
use crate::backup::create_graphs;
use aruna_core::id::NodeId;
use aruna_core::keyspaces::{
    DOCUMENT_INDEX_KEYSPACE, GRAPH_SPACE_PREFIX, PENDING_PROJECTION_KEYSPACE,
};
use aruna_core::metadata::{
    EventSize, MetadataBatch, MetadataBatchSource, MetadataEventPayload, MetadataEventRecord,
};
use aruna_core::storage_entries::{
    checkpoint_entry, document_event_key, logged_event_entries, metadata_document_key,
    path_claim_entry,
};
use aruna_core::structs::storage::metadata_registry::MetadataRegistryRecord;
use aruna_core::user::id::UserId;
use commonstorage::backup::{BackupError, RowWriter};
use commonstorage::{Database, KeyspaceOptions};
use craqle::{
    CraqleNode, CraqleOptions, GraphId, GraphReplicaSnapshot, SearchStorage, SharedStore,
};
use serde::Deserialize;
use std::path::Path;
use ulid::Ulid;

/// Writes each event of the log `name` anew, with the size row of the new form.
pub(super) fn rewrite_events(run: &mut Run<'_>, name: &str) -> Result<(), BackupError> {
    let old = run.old;
    let mut reader = EventReader::new(old);
    run.each_row(name, |new, key, value| {
        let replaced = reader.replaced;
        let event = reader.read(key, value)?;
        if event.is_create() {
            // A create that waits for its registry row claims its path already.
            let entry = metadata_document_key(event.record.document_id);
            let is_entered = old.get(DOCUMENT_INDEX_KEYSPACE, &entry)?.is_some();
            if !is_entered && old.get(PENDING_PROJECTION_KEYSPACE, key)?.is_some() {
                new.write_entry(path_claim_entry(&event.record))?;
            }
        }
        for entry in logged_event_entries(&event)? {
            new.write_entry(entry)?;
        }
        // The checkpoints of the old node have their marks already.
        if let Some(mark) = checkpoint_entry(&event).filter(|_| reader.replaced > replaced) {
            new.write_entry(mark)?;
        }
        Ok(Fate::Rewritten)
    })?;
    if reader.replaced > 0 {
        run.notes.push(format!(
            "{} edits from before release 3.0.0-alpha.134 stand for the present state of their \
             documents now. Their own text is lost",
            reader.replaced
        ));
    }
    Ok(())
}

/// Drops the old size rows, since [`rewrite_events`] writes them.
pub(super) fn drop_sizes(run: &mut Run<'_>, name: &str) -> Result<(), BackupError> {
    run.each_row(name, |_, _, value| {
        decode::<EventSize>(value)?;
        Ok(Fate::Dropped)
    })
}

/// Reads the events of the old log as this release stores them. It wants the events of a document
/// from the first one on: only the first old edit of a document takes the state of its graph.
pub(super) struct EventReader<'a> {
    old: &'a OldNode,
    /// The graphs of the old node, once an old edit needed one.
    graphs: Option<CraqleNode>,
    /// The document of the last create, and that of the last old edit.
    created: Option<Ulid>,
    edited: Option<Ulid>,
    /// How many old edits it replaced by checkpoints.
    replaced: u64,
}

impl<'a> EventReader<'a> {
    pub(super) fn new(old: &'a OldNode) -> Self {
        Self {
            old,
            graphs: None,
            created: None,
            edited: None,
            replaced: 0,
        }
    }

    /// The event in the row `key` with `value` of the old event log.
    pub(super) fn read(
        &mut self,
        key: &[u8],
        value: &[u8],
    ) -> Result<MetadataEventRecord, RowError> {
        let event: OldEvent = decode(value)?;
        let document_id = event.record.document_id;
        if key != document_event_key(document_id, event.event_id).as_ref() {
            return Err(RowError::unreadable("its key names another event"));
        }
        let payload = match event.payload {
            OldPayload::Scaffold {
                name,
                description,
                date_published,
                license,
            } => MetadataEventPayload::Scaffold {
                name,
                description,
                date_published,
                license,
            },
            OldPayload::RoCrate { jsonld } => MetadataEventPayload::RoCrate { jsonld },
            OldPayload::ApplyBatch { batch, authored } => {
                MetadataEventPayload::ApplyBatch { batch, authored }
            }
            OldPayload::Checkpoint { snapshot } => MetadataEventPayload::Checkpoint { snapshot },
            OldPayload::ReplaceRoCrate { .. }
            | OldPayload::UpsertDataEntity { .. }
            | OldPayload::UpsertContextualEntity { .. } => {
                self.replaced += 1;
                let is_first = self.edited.replace(document_id) != Some(document_id);
                let snapshot = match is_first {
                    true => self.graph_state(&event.record.graph_iri)?,
                    false => None,
                };
                MetadataEventPayload::Checkpoint { snapshot }
            }
        };
        let event = MetadataEventRecord {
            event_id: event.event_id,
            record: event.record,
            user_id: event.user_id,
            node_id: event.node_id,
            payload,
            occurred_at_ms: event.occurred_at_ms,
        };
        if event.is_create() && self.created.replace(document_id) == Some(document_id) {
            return Err(RowError::unreadable("its document has a create already"));
        }
        Ok(event)
    }

    /// What `graph` holds now, or nothing if the node has no such graph. The first call reads the
    /// graphs of the old node into memory.
    fn graph_state(&mut self, graph: &str) -> Result<Option<Box<GraphReplicaSnapshot>>, RowError> {
        let graphs = match &mut self.graphs {
            Some(graphs) => graphs,
            none => none.insert(read_graphs(self.old)?),
        };
        let snapshot = graphs.graph_snapshot(&GraphId::new(graph));
        let snapshot = snapshot.map_err(RowError::unreadable)?;
        Ok((!snapshot.clock.0.is_empty()).then(|| Box::new(snapshot)))
    }
}

/// An event as release 3.0.0-alpha.159 stored it. Only its payload differs.
#[derive(Deserialize)]
pub(super) struct OldEvent {
    pub(super) event_id: Ulid,
    pub(super) record: MetadataRegistryRecord,
    user_id: UserId,
    node_id: NodeId,
    payload: OldPayload,
    occurred_at_ms: u64,
}

/// The payloads in the order of their stored numbers.
#[derive(Deserialize)]
enum OldPayload {
    Scaffold {
        name: String,
        description: String,
        date_published: String,
        license: Option<String>,
    },
    RoCrate {
        jsonld: String,
    },
    ReplaceRoCrate {
        #[serde(rename = "jsonld")]
        _jsonld: String,
    },
    UpsertDataEntity {
        #[serde(rename = "jsonld")]
        _jsonld: String,
    },
    UpsertContextualEntity {
        #[serde(rename = "jsonld")]
        _jsonld: String,
    },
    ApplyBatch {
        batch: MetadataBatch,
        authored: MetadataBatchSource,
    },
    Checkpoint {
        snapshot: Option<Box<GraphReplicaSnapshot>>,
    },
}

/// The graphs of the old node in a database in memory, since Craqle writes when it opens one.
fn read_graphs(old: &OldNode) -> Result<CraqleNode, BackupError> {
    let database = Database::memory();
    create_graphs(&database)?;
    for name in old.names()? {
        if !name.starts_with(GRAPH_SPACE_PREFIX) {
            continue;
        }
        let rows = database.keyspace(&name, KeyspaceOptions::default())?;
        rows.clear()?;
        let mut writer = RowWriter::new(&database, rows);
        for row in old.rows(&name)? {
            let (key, value) = row?;
            writer.insert(key, value)?;
        }
        writer.finish()?;
    }
    let shared = SharedStore {
        database,
        prefix: GRAPH_SPACE_PREFIX,
        search_folder: Path::new(""),
    };
    let options = CraqleOptions::new().with_search_storage(SearchStorage::Memory);
    let opened = CraqleNode::open_shared(shared, options);
    opened.map_err(|error| std::io::Error::other(error).into())
}
