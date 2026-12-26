//! Moves the registry rows of documents aside when this node leaves their shard and enters them
//! again when it holds the shard once more.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use ulid::Ulid;

use crate::document_apply::ApplyError;
use crate::document_apply::registry::{record_fenced, record_hidden};
use crate::errors::ConversionError;
use crate::id::NodeId;
use crate::keyspaces::{
    DOCUMENT_INDEX_KEYSPACE, EVENT_LOG_KEYSPACE, LEFT_RECORD_KEYSPACE,
    MATERIALIZATION_STATUS_KEYSPACE, METADATA_INDEX_KEYSPACE,
};
use crate::metadata::{
    MaterializationState, MaterializationStatusRecord, MetadataEventRecord, OpeningRule,
};
use crate::placement::{bucket_membership, is_draining_holder, shard_subject_bytes};
use crate::row_plan::{PlanRows, PlanStop, Planned, RowPlan};
use crate::rows::HeldChange;
use crate::storage_entries::{
    event_log_prefix, hidden_record_entry, logged_event_reads, logged_event_value,
    materialization_status_key, metadata_document_key, metadata_registry_key,
    registry_delete_entries, registry_write_entries,
};
use crate::structs::identity::realm::RealmConfigDocument;
use crate::structs::placement::record::PlacementRef;
use crate::structs::storage::metadata_registry::MetadataRegistryRecord;
use crate::types::{Key, KeySpace, Value};

/// The row that keeps a record this node moved aside, below its shard.
pub fn left_record_key(placement: &PlacementRef, document_id: Ulid) -> Key {
    let mut key = left_record_prefix(placement).to_vec();
    key.extend_from_slice(&document_id.to_bytes());
    key.into()
}

pub fn left_record_prefix(placement: &PlacementRef) -> Key {
    shard_subject_bytes(placement).into()
}

/// Whether this node keeps the registry rows of `placement`: it holds the shard, is about to, or
/// still hands it over.
pub fn keeps_records(
    config: &RealmConfigDocument,
    placement: &PlacementRef,
    node_id: NodeId,
    now_ms: u64,
) -> bool {
    *placement == PlacementRef::NIL
        || (bucket_membership(config, placement, now_ms).members).contains(&node_id)
        || is_draining_holder(config, placement, node_id)
}

/// The change that moves `records`, given with their stored bytes, aside. It is made only while
/// the realm config in `held` and every record are unchanged, since a shard may come back.
pub fn leave_records(
    held: (KeySpace, Key, Option<Value>),
    records: &[(MetadataRegistryRecord, Value)],
) -> HeldChange {
    let mut change = HeldChange {
        held: vec![held],
        ..HeldChange::default()
    };
    for (record, bytes) in records {
        let row = metadata_registry_key(record.group_id, record.document_id);
        (change.held).push((METADATA_INDEX_KEYSPACE, row, Some(bytes.clone())));
        change.deletes.extend(registry_delete_entries(record));
        let left = left_record_key(&record.placement, record.document_id);
        change
            .writes
            .push((LEFT_RECORD_KEYSPACE, left, bytes.clone()));
    }
    change
}

/// Enters records that were moved aside again and answers those it entered. A record the shard's
/// events brought back meanwhile stays, and a document that was deleted does not return.
#[derive(Clone, Debug, PartialEq)]
pub struct EnterRecordsPlan {
    pub records: Vec<MetadataRegistryRecord>,
}

impl RowPlan for EnterRecordsPlan {
    type Output = Vec<MetadataRegistryRecord>;
    type Error = ApplyError;

    fn plan(
        &self,
        rows: &mut PlanRows,
    ) -> Result<Planned<Vec<MetadataRegistryRecord>>, PlanStop<ApplyError>> {
        let mut entered = Vec::new();
        let mut deletes = Vec::new();
        let mut writes = Vec::new();
        for record in &self.records {
            let left = left_record_key(&record.placement, record.document_id);
            rows.want(LEFT_RECORD_KEYSPACE, left);
            rows.want(
                DOCUMENT_INDEX_KEYSPACE,
                metadata_document_key(record.document_id),
            );
        }
        for record in &self.records {
            let left = left_record_key(&record.placement, record.document_id);
            // The finish of a save may have opened the entry since the scan read it.
            let Some(record) = rows.read(LEFT_RECORD_KEYSPACE, left.clone())? else {
                continue;
            };
            let record: MetadataRegistryRecord = decoded(&record)?;
            deletes.push((LEFT_RECORD_KEYSPACE, left));
            // A hidden document returns with a change that no deletion had seen, not with its shard.
            if record_hidden(rows, &record)? {
                writes.push(hidden_record_entry(&record).map_err(invalid)?);
                continue;
            }
            let row = metadata_document_key(record.document_id);
            if rows.read(DOCUMENT_INDEX_KEYSPACE, row)?.is_some() || record_fenced(rows, &record)? {
                continue;
            }
            let record = opened_record(rows, &record)?;
            writes.extend(registry_write_entries(&record).map_err(invalid)?);
            entered.push(record);
        }
        Ok(Planned::changes(entered, deletes, writes))
    }

    fn conflict_retries() -> u32 {
        3
    }
}

/// The record with the readers its newest event names, if that waited for a graph which was built
/// while the record was aside, so no later commit of the graph lets them in.
fn opened_record(
    rows: &mut PlanRows,
    record: &MetadataRegistryRecord,
) -> Result<MetadataRegistryRecord, PlanStop<ApplyError>> {
    let mut record = record.clone();
    if record.public {
        return Ok(record);
    }
    let key = materialization_status_key(record.document_id);
    let status = rows.read(MATERIALIZATION_STATUS_KEYSPACE, key)?;
    let status = status.map(|bytes| decoded::<MaterializationStatusRecord>(&bytes));
    let built = status.transpose()?.is_some_and(|status| {
        status.event_id == record.last_event_id
            && status.state == MaterializationState::Materialized
    });
    if built {
        let reads = logged_event_reads(record.document_id, record.last_event_id);
        for (space, key) in reads.clone() {
            rows.want(space, key);
        }
        let [(space, later), (_, create)] = reads;
        let values = [rows.read(space, later)?, rows.read(space, create)?];
        let event = logged_event_value(record.last_event_id, &mut values.into_iter());
        let event = event.map(|bytes| decoded::<MetadataEventRecord>(&bytes));
        let event = (event.transpose()?).filter(|event| event.record.public);
        record.public = match event {
            Some(event) => opens(rows, &record, event.is_create())?,
            None => false,
        };
    }
    Ok(record)
}

/// Whether the newest event of a closed document, which is built, opens it as its commit would have.
/// A create opens only what no edit has closed.
fn opens(
    rows: &mut PlanRows,
    record: &MetadataRegistryRecord,
    is_create: bool,
) -> Result<bool, PlanStop<ApplyError>> {
    let log = event_log_prefix(record.document_id);
    let mut rule = OpeningRule::default();
    let mut closed = false;
    for (_, event) in rows.scan(EVENT_LOG_KEYSPACE, Some(log))? {
        let event: MetadataEventRecord = decoded(&event)?;
        closed |= event.closes();
        rule.take(event, |id| id == record.last_event_id);
    }
    Ok(match is_create {
        true => !closed,
        false => rule.opens(),
    })
}

fn decoded<T: serde::de::DeserializeOwned>(bytes: &[u8]) -> Result<T, ApplyError> {
    postcard::from_bytes(bytes).map_err(|error| ApplyError::Invalid(error.to_string()))
}

fn invalid(error: ConversionError) -> ApplyError {
    ApplyError::Invalid(error.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::calls::{IoCall, IoResult, Next};
    use crate::events::{Event, StorageEvent};
    use crate::keyspaces::{DOCUMENT_LIFECYCLE_KEYSPACE, GRAPH_LIFECYCLE_KEYSPACE};
    use crate::metadata::{GraphLifecycleRecord, MetadataBatchSource, MetadataEventPayload};
    use crate::operation::Operation;
    use crate::row_plan::PlanOperation;
    use crate::storage_entries::{create_event_entry, graph_lifecycle_entry};
    use crate::structs::identity::realm::RealmId;
    use crate::testing::batch_payload;

    fn record(updated_at_ms: u64) -> MetadataRegistryRecord {
        let document_id = Ulid::from_parts(3, 3);
        MetadataRegistryRecord {
            realm_id: RealmId::from_bytes([1; 32]),
            group_id: Ulid::from_parts(2, 2),
            document_id,
            document_path: "datasets/moved".to_string(),
            graph_iri: MetadataRegistryRecord::graph_iri_for(document_id),
            public: true,
            permission_path: String::new(),
            placement: PlacementRef {
                strategy_id: Ulid::from_parts(9, 9),
                shard: 4,
            },
            holder_node_ids: Vec::new(),
            created_at_ms: 1,
            updated_at_ms,
            establishing_event_id: Ulid::from_parts(4, 4),
            last_event_id: Ulid::from_parts(5, 5),
        }
    }

    fn bytes(record: &MetadataRegistryRecord) -> Value {
        postcard::to_allocvec(record).unwrap().into()
    }

    fn enter(rows: Vec<((KeySpace, Key), Option<Value>)>) -> Planned<Vec<MetadataRegistryRecord>> {
        let plan = EnterRecordsPlan {
            records: vec![record(7)],
        };
        let mut rows = PlanRows::with_rows(rows, 0);
        plan.plan(&mut rows).unwrap()
    }

    #[test]
    fn leaves_whole_entry() {
        let left = record(7);
        let config = (
            crate::keyspaces::REALM_CONFIG_KEYSPACE,
            Key::from(vec![1]),
            None,
        );
        let change = leave_records(config.clone(), &[(left.clone(), bytes(&left))]);
        assert_eq!(change.held[0], config);
        assert_eq!(change.deletes, registry_delete_entries(&left));
        let key = left_record_key(&left.placement, left.document_id);
        assert!(key.starts_with(left_record_prefix(&left.placement).as_ref()));
        assert_eq!(
            change.writes,
            vec![(LEFT_RECORD_KEYSPACE, key, bytes(&left))]
        );
    }

    /// The entered record that was moved aside as private while `state` of its graph is stored
    /// for `graph_event`, though its newest event, a create or a change, opens the document.
    fn returned(graph_event: Ulid, state: MaterializationState) -> MetadataRegistryRecord {
        let create = MetadataEventPayload::RoCrate {
            jsonld: "{}".to_string(),
        };
        let change = batch_payload(MetadataBatchSource::ReplaceRoCrate {
            jsonld: "{}".to_string(),
        });
        let [create, change] =
            [create, change].map(|payload| returned_after(payload, graph_event, state, None));
        assert_eq!(create, change);
        create
    }

    /// The same with a `closing` in the log that the newest event did not know.
    fn returned_after(
        payload: MetadataEventPayload,
        graph_event: Ulid,
        state: MaterializationState,
        closing: Option<MetadataEventRecord>,
    ) -> MetadataRegistryRecord {
        let open = record(7);
        let aside = MetadataRegistryRecord {
            public: false,
            ..open.clone()
        };
        let event = MetadataEventRecord {
            event_id: open.last_event_id,
            user_id: crate::user::id::UserId::nil(open.realm_id),
            node_id: iroh::SecretKey::from_bytes(&[7; 32]).public(),
            payload,
            occurred_at_ms: 1,
            record: open.clone(),
        };
        let status = MaterializationStatusRecord {
            event_id: graph_event,
            state,
            ..MaterializationStatusRecord::pending(&event, 1)
        };
        let lifecycle = crate::storage_entries::document_lifecycle_key(open.document_id);
        let graph = crate::storage_entries::graph_lifecycle_key(&open.graph_iri);
        let encoded = |bytes: Vec<u8>| Some(Value::from(bytes));
        let (_, logged, value) = create_event_entry(&event).unwrap();
        let left = left_record_key(&aside.placement, aside.document_id);
        let mut rows = vec![
            ((LEFT_RECORD_KEYSPACE, left), Some(bytes(&aside))),
            (
                (
                    DOCUMENT_INDEX_KEYSPACE,
                    metadata_document_key(open.document_id),
                ),
                None,
            ),
            ((DOCUMENT_LIFECYCLE_KEYSPACE, lifecycle), None),
            ((GRAPH_LIFECYCLE_KEYSPACE, graph), None),
            (
                (
                    MATERIALIZATION_STATUS_KEYSPACE,
                    materialization_status_key(open.document_id),
                ),
                encoded(postcard::to_allocvec(&status).unwrap()),
            ),
        ];
        for (space, key) in logged_event_reads(open.document_id, open.last_event_id) {
            let value = (key == logged).then(|| value.clone());
            rows.push(((space, key), value));
        }
        let mut log = vec![(logged, value)];
        log.extend(closing.map(|closing| {
            let (_, key, value) = create_event_entry(&closing).unwrap();
            (key, value)
        }));
        let mut enter = PlanOperation::new(EnterRecordsPlan {
            records: vec![aside],
        });
        let mut next = enter.first().unwrap();
        loop {
            let result = match next {
                Next::Call(IoCall::Read(asked)) => {
                    let value = |row| rows.iter().find(|(known, _)| *known == row).unwrap();
                    IoResult::Values(asked.into_iter().map(|row| value(row).1.clone()).collect())
                }
                Next::Call(IoCall::Effect(_)) => {
                    let log = StorageEvent::IterResult {
                        values: log.clone(),
                        next_start_after: None,
                    };
                    IoResult::Event(Box::new(Event::Storage(log)))
                }
                Next::Call(_) => IoResult::Done,
                Next::Done(mut records) => return records.remove(0),
                other => panic!("the plan ends: {other:?}"),
            };
            next = enter.next(result).unwrap();
        }
    }

    // A save whose author did not know what closed the document opens it neither here nor in the
    // commit of its graph.
    #[test]
    fn refused_opening_stays() {
        let save = || {
            batch_payload(MetadataBatchSource::ReplaceRoCrate {
                jsonld: "{}".to_string(),
            })
        };
        let mut closed = record(6);
        (closed.public, closed.last_event_id) = (false, Ulid::from_parts(4, 9));
        let closing = MetadataEventRecord {
            event_id: closed.last_event_id,
            user_id: crate::user::id::UserId::nil(closed.realm_id),
            node_id: iroh::SecretKey::from_bytes(&[8; 32]).public(),
            payload: save(),
            occurred_at_ms: 1,
            record: closed,
        };
        let newest = record(7).last_event_id;
        let built = MaterializationState::Materialized;
        assert!(!returned_after(save(), newest, built, Some(closing)).public);
        assert!(returned_after(save(), newest, built, None).public);
    }

    // A record that waited for its graph returns open only if that graph is there; otherwise the
    // commit of the graph opens it.
    #[test]
    fn returns_with_readers() {
        let newest = record(7).last_event_id;
        assert!(returned(newest, MaterializationState::Materialized).public);
        assert!(!returned(newest, MaterializationState::Pending).public);
        let older = Ulid::from_parts(4, 4);
        assert!(!returned(older, MaterializationState::Materialized).public);
    }

    #[test]
    fn enters_unless_known() {
        let row = metadata_document_key(record(7).document_id);
        let (space, graph, _) = graph_lifecycle_entry(&GraphLifecycleRecord::deleted(
            record(7).graph_iri,
            record(7).realm_id,
            record(7).group_id,
            record(7).document_id,
            9,
        ))
        .unwrap();
        assert_eq!(space, GRAPH_LIFECYCLE_KEYSPACE);
        let lifecycle = crate::storage_entries::document_lifecycle_key(record(7).document_id);
        let left = left_record_key(&record(7).placement, record(7).document_id);
        let absent = |index: Option<Value>, tombstone: Option<Value>| {
            vec![
                (
                    (LEFT_RECORD_KEYSPACE, left.clone()),
                    Some(bytes(&record(7))),
                ),
                ((DOCUMENT_INDEX_KEYSPACE, row.clone()), index),
                ((DOCUMENT_LIFECYCLE_KEYSPACE, lifecycle.clone()), None),
                ((GRAPH_LIFECYCLE_KEYSPACE, graph.clone()), tombstone),
            ]
        };
        let entered = enter(absent(None, None));
        assert_eq!(entered.output, vec![record(7)]);
        let key = metadata_registry_key(record(7).group_id, record(7).document_id);
        assert_eq!(entered.writes[0].0, METADATA_INDEX_KEYSPACE);
        assert_eq!(entered.writes[0].1, key);

        // A newer row from the shard's events stays, and a deleted document stays away.
        let known = enter(absent(Some(bytes(&record(8))), None));
        assert!(known.output.is_empty() && known.writes.is_empty());
        let tombstone = GraphLifecycleRecord::deleted(
            record(7).graph_iri,
            record(7).realm_id,
            record(7).group_id,
            record(7).document_id,
            9,
        );
        let deleted = Some(postcard::to_allocvec(&tombstone).unwrap().into());
        let gone = enter(absent(None, deleted));
        assert!(gone.output.is_empty() && gone.writes.is_empty());
        assert_eq!(gone.deletes.len(), 1);
    }
}
