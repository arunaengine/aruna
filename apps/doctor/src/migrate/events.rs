//! Writes the metadata events of the old node in their new form: a create under the id of its
//! document alone, and every other event with its size beside it.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::rows::{Fate, OldNode, RowError, Run, decode};
use crate::backup::create_graphs;
use aruna_core::id::NodeId;
use aruna_core::keyspaces::{
    DEAD_LETTER_KEYSPACE, DOCUMENT_INDEX_KEYSPACE, DOCUMENT_JOB_KEYSPACE, GRAPH_SPACE_PREFIX,
    MATERIALIZATION_STATUS_KEYSPACE, PENDING_PROJECTION_KEYSPACE,
};
use aruna_core::metadata::{
    EventSize, MaterializationState, MaterializationStatusRecord, MetadataBatch,
    MetadataBatchSource, MetadataEventPayload, MetadataEventRecord, MetadataMaterializationRecord,
};
use aruna_core::storage_entries::{
    checkpoint_entry, document_event_key, document_job_entry, document_job_key,
    logged_event_entries, materialization_job_entry, materialization_status_key,
    metadata_document_key, path_claim_entry,
};
use aruna_core::structs::placement::record::PlacementRef;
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
    let (mut reader, mut renewed, mut waiting) = (EventReader::new(old), None, 0_u64);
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
            // The rows of an edit that did not reach its graph have the key of the event.
            if old.get(PENDING_PROJECTION_KEYSPACE, key)?.is_some()
                || old.get(DOCUMENT_JOB_KEYSPACE, key)?.is_some()
                || old.get(DEAD_LETTER_KEYSPACE, key)?.is_some()
            {
                waiting += 1;
            }
        }
        let document_id = Some(event.record.document_id);
        if renewed != document_id
            && let Some(attempts) = renewed_attempts(old, &event)?
        {
            let job = MetadataMaterializationRecord {
                attempts,
                ..MetadataMaterializationRecord::new(&event, event.occurred_at_ms)
            };
            new.write_entry(materialization_job_entry(&job)?)?;
            new.write_entry(document_job_entry(&job)?)?;
            renewed = document_id;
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
    if waiting > 0 {
        run.problems.push(format!(
            "{waiting} edits from before release 3.0.0-alpha.134 did not reach the graphs of their \
             documents on this node, so they would get lost. Start all nodes of the old release \
             again and keep them running until each of these edits or a newer one of its document \
             went through"
        ));
    }
    Ok(())
}

/// The attempts of a job that makes the text of a document with this merged edit anew from its
/// graph, or none. The old release left late edits and entities that nothing names out of it. The
/// job needs the readers of the document and the attempts of the status. A failed edit stays failed.
fn renewed_attempts(old: &OldNode, event: &MetadataEventRecord) -> Result<Option<u32>, RowError> {
    if !matches!(event.payload, MetadataEventPayload::ApplyBatch { .. }) {
        return Ok(None);
    }
    let (edit, id) = (&event.record, event.record.document_id);
    let record = old.get(DOCUMENT_INDEX_KEYSPACE, &metadata_document_key(id))?;
    let status = old.get(
        MATERIALIZATION_STATUS_KEYSPACE,
        &materialization_status_key(id),
    )?;
    let job = old.get(DOCUMENT_JOB_KEYSPACE, &document_job_key(id, event.event_id))?;
    let (Some(record), Some(status), None) = (record, status, job) else {
        return Ok(None);
    };
    let record: MetadataRegistryRecord = decode(&record)?;
    let status: MaterializationStatusRecord = decode(&status)?;
    let is_made =
        status.event_id == event.event_id && status.state == MaterializationState::Materialized;
    let renews = (is_made || status.event_id > event.event_id)
        && record.public == edit.public
        && record.permission_path == edit.permission_path;
    Ok(renews.then_some(status.attempts))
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
    /// The documents, with their shards, whose old edits stand for the state of a missing graph.
    pub(super) stateless: Vec<(Ulid, PlacementRef)>,
}

impl<'a> EventReader<'a> {
    pub(super) fn new(old: &'a OldNode) -> Self {
        Self {
            old,
            graphs: None,
            created: None,
            edited: None,
            replaced: 0,
            stateless: Vec::new(),
        }
    }

    /// The event in the row `key` with `value` of the old event log.
    pub(super) fn read(
        &mut self,
        key: &[u8],
        value: &[u8],
    ) -> Result<MetadataEventRecord, RowError> {
        let mut event: OldEvent = decode(value)?;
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
                if is_first && snapshot.is_none() {
                    self.stateless.push((document_id, event.record.placement));
                }
                // That state has the readers of now, and not those the edit gave it once.
                let entry = metadata_document_key(document_id);
                if is_first && let Some(entry) = self.old.get(DOCUMENT_INDEX_KEYSPACE, &entry)? {
                    event.record.public = decode::<MetadataRegistryRecord>(&entry)?.public;
                }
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

#[cfg(test)]
pub(super) mod tests {
    use super::super::rows::NewRows;
    use super::super::tests::OldFolder;
    use super::*;
    use crate::bundle::tests::insert;
    use crate::copy::tests::node_rows;
    use crate::tests::fixtures::{named_kind, open_database};
    use aruna_core::keyspaces::{
        EVENT_LOG_KEYSPACE, EVENT_SIZE_KEYSPACE, MATERIALIZATION_JOB_KEYSPACE,
        METADATA_CHECKPOINT_KEYSPACE, PATH_CLAIM_KEYSPACE,
    };
    use serde::Serialize;

    /// The payloads that no release writes since 3.0.0-alpha.134, at their stored numbers.
    #[derive(Serialize)]
    pub(in crate::migrate) enum OldEdit {
        _Scaffold,
        _RoCrate,
        ReplaceRoCrate { jsonld: String },
        UpsertDataEntity { jsonld: String },
        UpsertContextualEntity { jsonld: String },
    }

    /// The create of a document that has a graph, with its key.
    pub(in crate::migrate) fn first_create(old: &OldFolder) -> (Vec<u8>, OldEvent) {
        let rows = node_rows(&old.from);
        let creates = rows
            .iter()
            .filter(|((space, _), _)| space == EVENT_LOG_KEYSPACE);
        let mut creates = creates.map(|((_, key), value)| (key.clone(), value));
        let (key, value) = creates
            .find(|(key, _)| {
                let document = (DOCUMENT_INDEX_KEYSPACE.to_string(), key[..16].to_vec());
                rows.contains_key(&document)
            })
            .unwrap();
        (key, decode(value).unwrap())
    }

    /// Adds `edit` to the document of `event`, `later` milliseconds after it.
    pub(in crate::migrate) fn add_edit(
        old: &OldFolder,
        event: &OldEvent,
        later: u64,
        edit: OldEdit,
    ) -> Vec<u8> {
        let event_id = Ulid::from_parts(event.event_id.timestamp_ms() + later, 1);
        let row = (
            event_id,
            &event.record,
            event.user_id,
            event.node_id,
            edit,
            event.occurred_at_ms + later,
        );
        let key = document_event_key(event.record.document_id, event_id).to_vec();
        let value = postcard::to_allocvec(&row).unwrap();
        insert(&open_database(&old.from), EVENT_LOG_KEYSPACE, &key, &value);
        key
    }

    #[test]
    fn events_keep_content() {
        for number in 1..=6 {
            let old = OldFolder::new(named_kind(), number);
            let before = node_rows(&old.from);
            let new = old.step(EVENT_LOG_KEYSPACE);
            assert_eq!(new.unreadable, Vec::<String>::new());
            assert_eq!(new.notes, Vec::<String>::new());
            let (mut creates, mut later) = (0, 0);
            for ((space, key), value) in &before {
                if space != EVENT_LOG_KEYSPACE {
                    continue;
                }
                let row =
                    |space: &str, key: &[u8]| new.rows.get(&(space.to_string(), key.to_vec()));
                let is_create = row(EVENT_LOG_KEYSPACE, key).is_none();
                let written = row(EVENT_LOG_KEYSPACE, if is_create { &key[..16] } else { key });
                let written = written.expect("each event has its row");
                // Only the number of the payload may differ, and creates kept theirs.
                assert_eq!(written.len(), value.len());
                let differing = value.iter().zip(written).filter(|(old, new)| old != new);
                let differing: Vec<_> = differing.map(|(old, new)| (*old, *new)).collect();
                if is_create {
                    creates += 1;
                    assert_eq!(differing, []);
                    assert_eq!(row(EVENT_SIZE_KEYSPACE, key), None);
                } else {
                    later += 1;
                    assert!(matches!(differing[..], [(5, 2) | (6, 3)]), "{differing:?}");
                    let size = before.get(&(EVENT_SIZE_KEYSPACE.to_string(), key.clone()));
                    assert_eq!(row(EVENT_SIZE_KEYSPACE, key), size);
                }
            }
            assert!(creates > 40 && later > 0, "{creates} {later}");
        }
    }

    /// The jobs that the step writes, each with its row in the order of time.
    fn jobs(old: &OldFolder) -> Vec<MetadataMaterializationRecord> {
        let rows = old.step(EVENT_LOG_KEYSPACE).rows;
        let count = |name: &str| rows.keys().filter(|(space, _)| space == name).count();
        let jobs = rows
            .iter()
            .filter(|((space, _), _)| space == DOCUMENT_JOB_KEYSPACE);
        let jobs: Vec<MetadataMaterializationRecord> =
            jobs.map(|(_, value)| decode(value).unwrap()).collect();
        for job in &jobs {
            let (space, key, _) = materialization_job_entry(job).unwrap();
            assert!(rows.contains_key(&(space.to_string(), key.to_vec())));
        }
        assert_eq!(count(MATERIALIZATION_JOB_KEYSPACE), jobs.len());
        jobs
    }

    // Two documents got merged edits, one of them several, and each needs one job.
    #[test]
    fn merged_texts_renew() {
        for number in 1..=3 {
            let old = OldFolder::new(named_kind(), number);
            let found = jobs(&old);
            let documents: Vec<_> = found
                .iter()
                .map(|job| job.document_id.to_string())
                .collect();
            assert_eq!(
                documents,
                ["01MAKP56QT000109KMQ4MTZ5ED", "01MAKP57BW00010D65A130E7A5"],
                "node {number}"
            );
            // The node has this work already.
            let job = &found[0];
            let (space, key, value) = document_job_entry(job).unwrap();
            insert(&open_database(&old.from), space, &key, &value);
            assert!(
                jobs(&old)
                    .iter()
                    .all(|other| other.event_id != job.event_id)
            );
        }
    }

    // A document that everybody could read before must not open again.
    #[test]
    fn renewed_readers_stay() {
        let old = OldFolder::new(named_kind(), 2);
        let document_id = jobs(&old)[0].document_id;
        let key = metadata_document_key(document_id);
        let row = (DOCUMENT_INDEX_KEYSPACE.to_string(), key.to_vec());
        let mut record: MetadataRegistryRecord = decode(&node_rows(&old.from)[&row]).unwrap();
        record.public = !record.public;
        let value = postcard::to_allocvec(&record).unwrap();
        insert(
            &open_database(&old.from),
            DOCUMENT_INDEX_KEYSPACE,
            &key,
            &value,
        );
        assert!(jobs(&old).iter().all(|job| job.document_id != document_id));
    }

    // Such a document has no graph of its newest edit, and a job would not change that.
    #[test]
    fn failed_edits_stay() {
        let old = OldFolder::new(named_kind(), 1);
        let single = jobs(&old)[1].document_id;
        let key = materialization_status_key(single);
        let row = (MATERIALIZATION_STATUS_KEYSPACE.to_string(), key.to_vec());
        let mut status: MaterializationStatusRecord = decode(&node_rows(&old.from)[&row]).unwrap();
        status.state = MaterializationState::Failed;
        let value = postcard::to_allocvec(&status).unwrap();
        insert(
            &open_database(&old.from),
            MATERIALIZATION_STATUS_KEYSPACE,
            &key,
            &value,
        );
        assert!(jobs(&old).iter().all(|job| job.document_id != single));
    }

    #[test]
    fn waiting_creates_claim() {
        for (number, waiting) in [(1, 0), (2, 1), (3, 3), (4, 0)] {
            let new = OldFolder::new(named_kind(), number).step(EVENT_LOG_KEYSPACE);
            let claims = new
                .rows
                .keys()
                .filter(|(space, _)| space == PATH_CLAIM_KEYSPACE);
            assert_eq!(claims.count(), waiting, "node {number}");
        }
    }

    #[test]
    fn old_edits_restate() {
        let old = OldFolder::new(named_kind(), 1);
        let (_, mut event) = first_create(&old);
        // The edits gave the document other readers than its entry has now.
        event.record.public = !event.record.public;
        let jsonld = || "{}".to_string();
        let edits = [
            OldEdit::ReplaceRoCrate { jsonld: jsonld() },
            OldEdit::UpsertDataEntity { jsonld: jsonld() },
            OldEdit::UpsertContextualEntity { jsonld: jsonld() },
        ];
        let edits = (1..)
            .zip(edits)
            .map(|(later, edit)| add_edit(&old, &event, later, edit));
        let edits: Vec<_> = edits.collect();

        let new = old.step(EVENT_LOG_KEYSPACE);

        assert_eq!(new.unreadable, Vec::<String>::new());
        assert!(new.notes[0].starts_with("3 edits"), "{:?}", new.notes);
        for (number, key) in edits.into_iter().enumerate() {
            let log = (EVENT_LOG_KEYSPACE.to_string(), key.clone());
            let restated: MetadataEventRecord = decode(&new.rows[&log]).unwrap();
            assert_eq!(restated.restates(), number == 0);
            let (record, then) = (restated.record, event.record.public);
            let MetadataEventPayload::Checkpoint { snapshot } = restated.payload else {
                panic!("an old edit became {:?}", restated.payload);
            };
            // The first one holds the state with its readers, which the others do not change.
            assert_eq!(snapshot.is_some(), number == 0);
            assert_eq!(record.public == then, number > 0);
            assert!(snapshot.is_none_or(|snapshot| !snapshot.quads.is_empty()));
            let marker = (METADATA_CHECKPOINT_KEYSPACE.to_string(), key);
            assert_eq!(new.rows.get(&marker), Some(&Vec::new()));
        }
    }

    /// The graph lacks an edit that still waits, or that failed and is tried again.
    #[test]
    fn waiting_edits_stop() {
        let old = OldFolder::new(named_kind(), 1);
        let (_, event) = first_create(&old);
        let edits = [
            PENDING_PROJECTION_KEYSPACE,
            DOCUMENT_JOB_KEYSPACE,
            DEAD_LETTER_KEYSPACE,
        ];
        for (later, waits_in) in (1..).zip(edits) {
            let jsonld = "{}".to_string();
            let key = add_edit(&old, &event, later, OldEdit::ReplaceRoCrate { jsonld });
            let problems = || {
                let old = old.open();
                let mut run = Run::new(&old, NewRows::counted());
                rewrite_events(&mut run, EVENT_LOG_KEYSPACE).unwrap();
                run.problems
            };
            assert_eq!(problems().len(), usize::from(later > 1));
            insert(&open_database(&old.from), waits_in, &key, b"");
            let found = problems();
            let count = format!("{later} edits from before");
            assert!(found[0].starts_with(&count), "{waits_in}: {found:?}");
        }
    }

    #[test]
    fn refuses_odd_events() {
        let old = OldFolder::new(named_kind(), 1);
        let (key, mut event) = first_create(&old);
        let value = node_rows(&old.from)[&(EVENT_LOG_KEYSPACE.to_string(), key.clone())].clone();
        // The same event under the key of a later one, and a second create.
        let mut other = key.clone();
        other[31] ^= 1;
        insert(
            &open_database(&old.from),
            EVENT_LOG_KEYSPACE,
            &other,
            &value,
        );
        let odd = old.step(EVENT_LOG_KEYSPACE).unreadable;
        assert!(odd[0].contains("its key names another event"), "{odd:?}");

        event.event_id = Ulid::from_bytes(*other.last_chunk().unwrap());
        let second = [
            postcard::to_allocvec(&event.event_id).unwrap(),
            value[27..].to_vec(),
        ];
        insert(
            &open_database(&old.from),
            EVENT_LOG_KEYSPACE,
            &other,
            &second.concat(),
        );
        let odd = old.step(EVENT_LOG_KEYSPACE).unreadable;
        assert!(odd[0].contains("a create already"), "{odd:?}");
    }
}
