//! Decides which registry records a caller may read locally: their graphs are not deleted, the
//! caller's read rules or public visibility admit them, and the request policies allow the read.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::{BTreeSet, HashSet};

use aruna_core::calls::{IoCall, IoResult, Next};
use aruna_core::effects::Effect;
use aruna_core::keyspaces::{
    DOCUMENT_INDEX_KEYSPACE, GRAPH_LIFECYCLE_KEYSPACE, METADATA_INDEX_KEYSPACE,
};
use aruna_core::metadata::{GraphLifecycleRecord, MetadataEffect, MetadataError, MetadataEvent};
use aruna_core::operation::{Operation, boxed_suboperation};
use aruna_core::placement::cover::ShardSet;
use aruna_core::storage_entries::{
    graph_lifecycle_key, metadata_document_key, metadata_registry_key,
};
use aruna_core::structs::identity::auth::AuthContext;
use aruna_core::structs::identity::realm::RealmId;
use aruna_core::structs::storage::metadata_registry::MetadataRegistryRecord;
use aruna_core::types::{GroupId, Key, Value};
use tracing::{debug_span, field};

use crate::metadata::api::MetadataApiError;
use crate::metadata::api::access::{ReadAccess, ReadAccessOperation};
use crate::metadata::deletion_guard::{answer, metadata_call};
use crate::metadata::live_records::{LiveRecordsError, LiveRecordsOperation};
use crate::metadata::registry_cache::cache_answer;
use crate::metadata::span_timing::ReadTiming;

type Turn<T> = Result<Next<T>, MetadataError>;

/// The registry records a caller may read here, with the number of groups its read rules cover.
#[derive(Debug, PartialEq)]
pub struct VisibleRecords {
    pub records: Vec<MetadataRegistryRecord>,
    pub readable_groups: usize,
}

/// The records of `records` a caller may read here, in their order: a graph filter, group or set
/// of shards narrows the candidates first, then those with a deleted graph or document go, and
/// the caller's read access decides the rest.
#[derive(Debug, PartialEq)]
pub struct ReadScopeOperation {
    realm_id: RealmId,
    auth: Option<AuthContext>,
    candidates: Vec<MetadataRegistryRecord>,
    /// The candidates without the deleted ones, once their lifecycle was read.
    live: Option<Vec<MetadataRegistryRecord>>,
    /// The listed records and the graph filter's length, for the selection span.
    counts: (usize, usize),
    timing: ReadTiming,
}

impl ReadScopeOperation {
    pub fn new(
        (realm_id, auth): (RealmId, Option<AuthContext>),
        records: &[MetadataRegistryRecord],
        (graph_iris, group_id): (Option<&[String]>, Option<GroupId>),
        shards: Option<&ShardSet>,
    ) -> Self {
        let graphs = graph_iris.map(|graphs| graphs.iter().collect::<HashSet<_>>());
        let candidates = (records.iter())
            .filter(|record| {
                graphs
                    .as_ref()
                    .is_none_or(|graphs| graphs.contains(&record.graph_iri))
                    && group_id.is_none_or(|group_id| record.group_id == group_id)
                    && shards.is_none_or(|shards| shards.contains(&record.placement))
            })
            .cloned()
            .collect();
        Self {
            realm_id,
            auth,
            candidates,
            live: None,
            counts: (records.len(), graph_iris.map_or(0, <[String]>::len)),
            timing: ReadTiming::default(),
        }
    }

    // Records how the selection decided each candidate, as the handle's selection span did.
    fn visible(
        &self,
        live: Vec<MetadataRegistryRecord>,
        access: &ReadAccess,
    ) -> Vec<MetadataRegistryRecord> {
        let evaluated = self.candidates.len();
        let deleted = evaluated - live.len();
        let public = live.iter().filter(|record| record.public).count();
        let private = live.len() - public;
        let visible = (live.into_iter())
            .filter(|record| access.shows(record))
            .collect::<Vec<_>>();
        let timing = &self.timing;
        timing.note("filtered_count", (self.counts.0 - evaluated) as u64);
        timing.note("deleted_count", deleted as u64);
        timing.note("public_count", public as u64);
        timing.note("private_checked_count", private as u64);
        timing.note("denied_count", (public + private - visible.len()) as u64);
        timing.note("visible_count", visible.len() as u64);
        timing.finish(None);
        visible
    }
}

impl Operation for ReadScopeOperation {
    type Output = VisibleRecords;
    type Error = MetadataError;

    fn stamp(&mut self, now_ms: u64) {
        self.timing.stamp(now_ms);
    }

    fn first(&mut self) -> Turn<VisibleRecords> {
        self.timing.open(debug_span!(
            "metadata.authorization.select_records",
            record_count = self.counts.0 as u64,
            graph_filter_count = self.counts.1 as u64,
            visible_count = field::Empty,
            deleted_count = field::Empty,
            filtered_count = field::Empty,
            public_count = field::Empty,
            private_checked_count = field::Empty,
            denied_count = field::Empty,
            elapsed_ms = field::Empty,
        ));
        let live = LiveRecordsOperation::new(self.candidates.clone(), None);
        Ok(Next::Call(IoCall::child(live)))
    }

    fn next(&mut self, result: IoResult) -> Turn<VisibleRecords> {
        let backend = |error: String| MetadataError::Backend(error);
        let Some(live) = self.live.take() else {
            let live = result.child::<Vec<MetadataRegistryRecord>, LiveRecordsError>()?;
            let live = live.map_err(|error| backend(error.to_string()))?;
            let access = ReadAccessOperation::new(self.realm_id, self.auth.clone(), &live);
            self.live = Some(live);
            return Ok(Next::Call(IoCall::child(access)));
        };
        let access = result.child::<ReadAccess, MetadataApiError>()?;
        let access = access.map_err(|error| backend(error.to_string()))?;
        Ok(Next::Done(VisibleRecords {
            records: self.visible(live, &access),
            readable_groups: access.group_count(),
        }))
    }
}

/// Tells after a scoped read whether each of its records still shows its graph to the same
/// callers. A commit since the count `since` of a query cache stamp may have changed a graph
/// together with who may read it, so the read may have joined both.
#[derive(Debug, PartialEq)]
pub struct RecheckScopeOperation {
    records: Vec<MetadataRegistryRecord>,
    since: u64,
    /// The rows of the records were read and still agree.
    agreed: bool,
}

impl RecheckScopeOperation {
    pub fn new(records: Vec<MetadataRegistryRecord>, since: u64) -> Self {
        Self {
            records,
            since,
            agreed: false,
        }
    }

    fn ask_changes(&self) -> Turn<bool> {
        let graph_iris = (self.records.iter())
            .map(|record| record.graph_iri.clone())
            .collect();
        let since = self.since;
        let changed = MetadataEffect::ChangedGraphs { graph_iris, since };
        Ok(Next::Call(IoCall::from(Effect::Metadata(changed))))
    }

    fn stands(&self, rows: Vec<Option<Value>>) -> Result<bool, MetadataError> {
        let invalid = |error: postcard::Error| MetadataError::Backend(error.to_string());
        for (used, row) in self.records.iter().zip(rows.as_chunks::<2>().0) {
            let [Some(record), lifecycle] = row else {
                return Ok(false);
            };
            let record: MetadataRegistryRecord = postcard::from_bytes(record).map_err(invalid)?;
            let lifecycle: Option<GraphLifecycleRecord> = (lifecycle.as_ref())
                .map(|row| postcard::from_bytes(row))
                .transpose()
                .map_err(invalid)?;
            let shown = |record: &MetadataRegistryRecord| {
                let path = record.permission_path.clone();
                (record.public, path, record.document_path.clone())
            };
            if lifecycle.is_some_and(|lifecycle| lifecycle.is_deleted())
                || record.graph_iri != used.graph_iri
                || shown(&record) != shown(used)
            {
                return Ok(false);
            }
        }
        Ok(true)
    }
}

impl Operation for RecheckScopeOperation {
    type Output = bool;
    type Error = MetadataError;

    fn first(&mut self) -> Turn<bool> {
        self.ask_changes()
    }

    fn next(&mut self, result: IoResult) -> Turn<bool> {
        if let IoResult::Values(rows) = result {
            self.agreed = self.stands(rows)?;
            if !self.agreed {
                return Ok(Next::Done(false));
            }
            // A change that ended meanwhile may have been undone in the rows by a later one.
            return self.ask_changes();
        }
        let MetadataEvent::ChangedGraphs { moved, graph_iris } = cache_answer(result)? else {
            return Err(MetadataError::Backend(
                "unexpected answer to a check for changed graphs".to_string(),
            ));
        };
        if moved || graph_iris.is_empty() || self.agreed {
            return Ok(Next::Done(!moved));
        }
        let changed: HashSet<String> = graph_iris.into_iter().collect();
        self.records
            .retain(|record| changed.contains(&record.graph_iri));
        let rows = self.records.iter().flat_map(|record| {
            let key = metadata_registry_key(record.group_id, record.document_id);
            let lifecycle = graph_lifecycle_key(&record.graph_iri);
            [
                (METADATA_INDEX_KEYSPACE, key),
                (GRAPH_LIFECYCLE_KEYSPACE, lifecycle),
            ]
        });
        Ok(Next::Call(IoCall::Read(rows.collect())))
    }
}

/// Reads the registry records of `graph_iris` by their documents.
pub(super) fn graph_records(graph_iris: &[String]) -> Result<IoCall, MetadataError> {
    let documents = graph_iris.iter().collect::<BTreeSet<_>>();
    let rows = documents.into_iter().map(|graph_iri| {
        let document_id = MetadataRegistryRecord::graph_document(graph_iri);
        document_id.map(|id| (DOCUMENT_INDEX_KEYSPACE, metadata_document_key(id)))
    });
    let rows = rows.collect::<Option<Vec<_>>>();
    Ok(IoCall::Read(rows.ok_or(MetadataError::GraphNotFound)?))
}

/// The records that [`graph_records`] found.
pub(super) fn found_records(
    result: IoResult,
) -> Result<Vec<MetadataRegistryRecord>, MetadataError> {
    let rows = result.values()?.into_iter().flatten();
    let records = rows.map(|row| {
        postcard::from_bytes(&row).map_err(|error| MetadataError::Backend(error.to_string()))
    });
    records.collect()
}

/// How often a scoped read starts again after its records changed, before it gives up.
pub(super) const RECHECK_TRIES: u32 = 4;

/// The failure of a scoped read whose records changed every time.
pub(super) fn scope_moved() -> MetadataError {
    let message = "documents of the read kept changing who may read them; try again";
    MetadataError::LocalUnavailable(message.to_string())
}

/// One read of the graphs of `records`, which the caller may read. It is refused as unavailable if
/// one of them was open to everybody and no longer is, since it may show what came after that.
pub fn checked_call(effect: MetadataEffect, records: &[MetadataRegistryRecord]) -> IoCall {
    let open = records.iter().filter(|record| record.public);
    let read = CheckedReadOperation {
        effect: Some(effect),
        open: open
            .map(|record| metadata_document_key(record.document_id))
            .collect(),
        read: None,
    };
    IoCall::from(Effect::SubOperation(boxed_suboperation(read, answer)))
}

#[derive(Debug, PartialEq)]
struct CheckedReadOperation {
    effect: Option<MetadataEffect>,
    open: Vec<Key>,
    read: Option<MetadataEvent>,
}

impl Operation for CheckedReadOperation {
    type Output = MetadataEvent;
    type Error = MetadataError;

    fn first(&mut self) -> Turn<MetadataEvent> {
        let effect = (self.effect.take())
            .ok_or_else(|| MetadataError::Backend("the checked read already ran".to_string()))?;
        Ok(Next::Call(metadata_call(effect)))
    }

    fn next(&mut self, result: IoResult) -> Turn<MetadataEvent> {
        let Some(read) = self.read.take() else {
            self.read = Some(cache_answer(result)?);
            let rows = std::mem::take(&mut self.open).into_iter();
            let rows = rows.map(|key| (DOCUMENT_INDEX_KEYSPACE, key)).collect();
            return Ok(Next::Call(IoCall::Read(rows)));
        };
        for row in result.values()?.into_iter().flatten() {
            let record: MetadataRegistryRecord = postcard::from_bytes(&row)
                .map_err(|error| MetadataError::Backend(error.to_string()))?;
            if !record.public {
                let message = "a document of the read closed meanwhile; try again";
                return Err(MetadataError::LocalUnavailable(message.to_string()));
            }
        }
        Ok(Next::Done(read))
    }
}

#[cfg(test)]
#[path = "visible_scope_tests.rs"]
pub(crate) mod call_tests;
