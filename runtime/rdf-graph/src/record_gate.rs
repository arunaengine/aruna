//! Checks for each graph a read touches whether its stored registry record lets the caller in.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::HashMap;
use std::hash::{BuildHasher, RandomState};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use aruna_core::handle::StoragePort;
use aruna_core::keyspaces::{DOCUMENT_INDEX_KEYSPACE, GRAPH_LIFECYCLE_KEYSPACE};
use aruna_core::metadata::graph_scope::RecordCheck;
use aruna_core::metadata::{GraphLifecycleRecord, MetadataError};
use aruna_core::rows::decode;
use aruna_core::storage_entries::{graph_lifecycle_key, metadata_document_key};
use aruna_core::structs::storage::metadata_registry::MetadataRegistryRecord;
use craqle::GraphPolicy;
use ulid::Ulid;

use crate::caches::QueryCache;

/// The graphs one read may see, by the check of its caller. It reads the latest records, so new
/// limits count at once; [`Self::stands`] tells afterwards whether the graphs read fit to them.
pub(crate) struct RecordGate {
    storage: Arc<dyn StoragePort>,
    check: RecordCheck,
    queries: Arc<QueryCache>,
    /// The count of applied graph writes before the read began.
    since: u64,
    state: RandomState,
    asked: Mutex<Asked>,
}

#[derive(Default)]
struct Asked {
    /// The readers each asked document had then; `None` for one the read may not see.
    readers: HashMap<Ulid, Option<u64>>,
    /// Whether a write came between a graph the read saw and its record.
    is_mixed: bool,
    failure: Option<MetadataError>,
}

impl RecordGate {
    pub(crate) fn new(
        storage: Arc<dyn StoragePort>,
        check: RecordCheck,
        queries: Arc<QueryCache>,
    ) -> Self {
        Self {
            storage,
            check,
            since: queries.applied_writes(),
            queries,
            state: RandomState::new(),
            asked: Mutex::default(),
        }
    }

    /// Whether the read may see the graph, which it found under `policy`. A record that cannot be
    /// read hides its graph, and the failure ends the read.
    pub(crate) fn admits(&self, graph_iri: &str, policy: &GraphPolicy) -> bool {
        let Some(document_id) = document_of(graph_iri) else {
            return false;
        };
        if let Some(known) = self.asked().readers.get(&document_id) {
            return known.is_some();
        }
        let record = self.checked_record(document_id);
        let admitted = record.filter(|record| self.check.passes(record));
        let is_mixed = admitted.as_ref().is_some_and(|record| {
            let same = policy.public == record.public
                && policy.permission_paths == [record.permission_path.as_str()];
            !same && self.is_changing(graph_iri)
        });
        let readers = admitted.map(|record| self.readers(&record));
        let mut asked = self.asked();
        asked.is_mixed |= is_mixed;
        asked.readers.insert(document_id, readers);
        readers.is_some()
    }

    /// The record of a graph the read has seen, while it still lets in the same readers.
    pub(crate) fn record(&self, graph_iri: &str) -> Option<MetadataRegistryRecord> {
        let document_id = document_of(graph_iri)?;
        let known = self.asked().readers.get(&document_id).copied().flatten()?;
        let record = self.checked_record(document_id)?;
        (self.readers(&record) == known).then_some(record)
    }

    /// Whether every graph the read has seen still has the readers it had then. A write since
    /// the read began may have changed a graph together with its record, so the read may have
    /// joined the old graph with the new record.
    pub(crate) fn stands(&self) -> Result<bool, MetadataError> {
        let mut asked = self.asked();
        if let Some(error) = asked.failure.take() {
            return Err(error);
        }
        let readers = std::mem::take(&mut asked.readers);
        let is_mixed = asked.is_mixed;
        drop(asked);
        if is_mixed {
            return Ok(false);
        }
        let seen = |graph_iri: &str| {
            document_of(graph_iri).is_some_and(|id| readers.get(&id).is_some_and(Option::is_some))
        };
        let (moved, changed) = self.queries.changed_among(seen, self.since);
        if moved {
            return Ok(false);
        }
        let changed: Vec<Ulid> = match changed {
            Some(graphs) => graphs.iter().filter_map(|iri| document_of(iri)).collect(),
            None => (readers.iter())
                .filter_map(|(document_id, readers)| readers.map(|_| *document_id))
                .collect(),
        };
        for document_id in &changed {
            let record = self.live_record(*document_id)?;
            let now = record.map(|record| self.readers(&record));
            if now != readers.get(document_id).copied().flatten() {
                return Ok(false);
            }
        }
        // A change that ended meanwhile may have been undone in the rows by a later one.
        Ok(changed.is_empty() || !self.queries.changed_among(seen, self.since).0)
    }

    /// Whether a write of the graph runs or has ended since the read began. A merge that came
    /// late may leave a graph another policy than its record for good, which mixes nothing.
    fn is_changing(&self, graph_iri: &str) -> bool {
        let (moved, unsure) = (self.queries).changed(vec![graph_iri.to_owned()], self.since);
        moved || !unsure.is_empty()
    }

    /// The latest record of a document. A failure is kept for the end of the read.
    fn checked_record(&self, document_id: Ulid) -> Option<MetadataRegistryRecord> {
        self.live_record(document_id).unwrap_or_else(|error| {
            self.asked().failure.get_or_insert(error);
            None
        })
    }

    /// The latest record of a document, unless its graph is deleted.
    fn live_record(
        &self,
        document_id: Ulid,
    ) -> Result<Option<MetadataRegistryRecord>, MetadataError> {
        let graph_iri = MetadataRegistryRecord::graph_iri_for(document_id);
        let rows = self.storage.stored_rows(&[
            (DOCUMENT_INDEX_KEYSPACE, metadata_document_key(document_id)),
            (GRAPH_LIFECYCLE_KEYSPACE, graph_lifecycle_key(&graph_iri)),
        ])?;
        let [Some(record), lifecycle] = rows.as_slice() else {
            return Ok(None);
        };
        let record: MetadataRegistryRecord = decode(record).map_err(backend)?;
        let lifecycle = lifecycle
            .as_ref()
            .map(|row| decode::<GraphLifecycleRecord>(row));
        let deleted = lifecycle.transpose().map_err(backend)?;
        let live = deleted.is_none_or(|lifecycle| !lifecycle.is_deleted());
        Ok((live && record.graph_iri == graph_iri).then_some(record))
    }

    /// What of a record decides who reads its graph and what a hit shows of it.
    fn readers(&self, record: &MetadataRegistryRecord) -> u64 {
        let path = (&record.permission_path, &record.document_path);
        self.state.hash_one((record.public, record.group_id, path))
    }

    fn asked(&self) -> MutexGuard<'_, Asked> {
        self.asked.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

fn document_of(graph_iri: &str) -> Option<Ulid> {
    let document_id = MetadataRegistryRecord::graph_document(graph_iri)?;
    // An id in another spelling names no graph.
    (MetadataRegistryRecord::graph_iri_for(document_id) == graph_iri).then_some(document_id)
}

fn backend(error: impl std::fmt::Display) -> MetadataError {
    MetadataError::Backend(error.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;
    use aruna_core::rows::encode;
    use aruna_core::structs::identity::realm::RealmId;
    use aruna_core::structs::placement::record::PlacementRef;
    use commonstorage::{Database, Keyspace, KeyspaceOptions};

    use crate::caches::{AppliedWrite, Readers};
    use crate::tests::Port;

    fn record(seed: u64, public: bool) -> MetadataRegistryRecord {
        let document_id = Ulid::from_parts(seed, 1);
        MetadataRegistryRecord {
            realm_id: RealmId::from_bytes([1; 32]),
            group_id: Ulid::from_parts(2, 2),
            document_id,
            document_path: format!("datasets/{seed}"),
            graph_iri: MetadataRegistryRecord::graph_iri_for(document_id),
            public,
            permission_path: format!("/r/g/meta/datasets/{seed}"),
            placement: PlacementRef::NIL,
            holder_node_ids: Vec::new(),
            created_at_ms: 1,
            updated_at_ms: 1,
            establishing_event_id: document_id,
            last_event_id: document_id,
        }
    }

    fn policy(record: &MetadataRegistryRecord) -> GraphPolicy {
        GraphPolicy {
            public: record.public,
            permission_paths: vec![record.permission_path.clone()],
        }
    }

    /// Whether the gate lets a read in that finds the graph as `record` names it.
    fn admits(gate: &RecordGate, record: &MetadataRegistryRecord) -> bool {
        gate.admits(&record.graph_iri, &policy(record))
    }

    struct Store {
        database: Database,
        records: Keyspace,
        queries: Arc<QueryCache>,
    }

    impl Store {
        fn new(records: &[MetadataRegistryRecord]) -> Self {
            let database = Database::memory();
            let options = KeyspaceOptions::default();
            let store = Self {
                records: database.keyspace(DOCUMENT_INDEX_KEYSPACE, options).unwrap(),
                database,
                queries: Arc::new(QueryCache::new()),
            };
            records.iter().for_each(|record| store.put(record));
            store
        }

        fn put(&self, record: &MetadataRegistryRecord) {
            let key = metadata_document_key(record.document_id);
            self.records.insert(key, encode(record).unwrap()).unwrap();
        }

        /// A gate that lets in the readers of public records.
        fn gate(&self) -> RecordGate {
            let check = RecordCheck::new(|record| record.public);
            RecordGate::new(
                Arc::new(Port(self.database.clone())),
                check,
                self.queries.clone(),
            )
        }

        fn write(&self, record: &MetadataRegistryRecord, readers: Readers) {
            let graphs = Some(vec![record.graph_iri.clone()]);
            let mut write = AppliedWrite::new(&self.queries, graphs);
            write.set_readers(|_| readers);
            self.put(record);
        }
    }

    // Only a graph whose stored record passes is seen, whatever the graph store holds.
    #[test]
    fn admits_by_record() {
        let store = Store::new(&[record(1, true), record(2, false)]);
        let gate = store.gate();
        assert!(admits(&gate, &record(1, true)));
        assert!(!admits(&gate, &record(2, false)), "private");
        assert!(!admits(&gate, &record(3, true)), "without a record");
        assert!(
            !gate.admits("urn:other", &GraphPolicy::default()),
            "no document"
        );
        let store = Store::new(&[record(10, true)]);
        let lower = record(10, true).graph_iri.to_lowercase();
        assert!(
            !store.gate().admits(&lower, &policy(&record(10, true))),
            "another spelling of the id"
        );
        assert_eq!(
            gate.record(&record(1, true).graph_iri),
            Some(record(1, true))
        );
        assert_eq!(gate.record(&record(2, false).graph_iri), None);
        assert_eq!(gate.stands(), Ok(true));
    }

    #[test]
    fn deleted_graph_hidden() {
        let store = Store::new(&[record(1, true)]);
        let gone = record(1, true);
        let lifecycle = GraphLifecycleRecord::deleted(
            gone.graph_iri.clone(),
            gone.realm_id,
            gone.group_id,
            gone.document_id,
            1,
        );
        let options = KeyspaceOptions::default();
        let rows = store.database.keyspace(GRAPH_LIFECYCLE_KEYSPACE, options);
        let key = graph_lifecycle_key(&gone.graph_iri);
        (rows.unwrap().insert(key, encode(&lifecycle).unwrap())).unwrap();
        assert!(!admits(&store.gate(), &gone));
    }

    // A graph that turned public while the read ran may have been read as it was before, so the
    // read does not stand. A write that left the readers alone does not disturb it.
    #[test]
    fn changed_readers_fail() {
        let store = Store::new(&[record(1, true), record(2, false)]);
        let gate = store.gate();
        assert!(admits(&gate, &record(1, true)));
        store.write(&record(1, true), Readers::Unknown);
        store.write(&record(2, true), Readers::Others);
        assert_eq!(
            gate.stands(),
            Ok(true),
            "the changed graph was not asked for"
        );

        let gate = store.gate();
        store.write(&record(2, false), Readers::Unknown);
        store.write(&record(2, true), Readers::Others);
        assert!(admits(&gate, &record(2, true)));
        assert_eq!(gate.stands(), Ok(false), "public only since the read began");

        let gate = store.gate();
        assert!(admits(&gate, &record(1, true)));
        store.write(&record(1, false), Readers::Unknown);
        assert_eq!(gate.stands(), Ok(false), "private since");
    }

    // The rows of a write are there before it ends. A read that began before them has the private
    // graph, which the public record must not let out.
    #[test]
    fn committed_write_noticed() {
        let store = Store::new(&[record(1, false)]);
        let gate = store.gate();
        let graphs = Some(vec![record(1, true).graph_iri]);
        let mut write = AppliedWrite::new(&store.queries, graphs);
        write.set_readers(|_| Readers::Others);
        store.put(&record(1, true));
        assert!(admits(&gate, &record(1, false)));
        assert_eq!(gate.stands(), Ok(false), "the graph was still private");

        let gate = store.gate();
        assert!(admits(&gate, &record(1, true)));
        assert_eq!(gate.stands(), Ok(true), "both are of the running write");
        drop(write);
        let gate = store.gate();
        assert!(admits(&gate, &record(1, false)));
        assert_eq!(gate.stands(), Ok(true), "another policy without a write");
    }

    // With more changes than the log keeps, every graph the read has seen is compared again.
    #[test]
    fn forgotten_changes_compared() {
        let store = Store::new(&[record(1, true)]);
        let gate = store.gate();
        assert!(admits(&gate, &record(1, true)));
        drop(AppliedWrite::new(&store.queries, None));
        assert_eq!(gate.stands(), Ok(true));
        let gate = store.gate();
        assert!(admits(&gate, &record(1, true)));
        store.put(&record(1, false));
        drop(AppliedWrite::new(&store.queries, None));
        assert_eq!(gate.stands(), Ok(false));
    }

    // A hit whose record cannot be read a second time must not vanish without a word.
    #[test]
    fn failed_reread_reported() {
        let document = record(1, true);
        let store = Store::new(std::slice::from_ref(&document));
        let gate = store.gate();
        assert!(admits(&gate, &document));
        let key = metadata_document_key(document.document_id);
        store.records.insert(key, vec![0_u8]).unwrap();
        assert!(gate.record(&document.graph_iri).is_none());
        assert!(gate.stands().is_err());
    }
}
