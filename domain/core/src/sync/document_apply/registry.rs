//! Stores metadata registry records, fencing out stale rows and deleted documents.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use byteview::ByteView;
use ulid::Ulid;

use super::reads::{realm_config, shared_config};
use super::{ApplyError, PlacementOutcome, Step, invalid};
use crate::deferred_topics::DocumentSyncDependency;
use crate::document::{DocumentChange, DocumentTarget};
use crate::errors::ConversionError;
use crate::keyspaces::{
    DOCUMENT_INDEX_KEYSPACE, DOCUMENT_LIFECYCLE_KEYSPACE, EVENT_LOG_KEYSPACE,
    GRAPH_LIFECYCLE_KEYSPACE, GROUP_DELETE_KEYSPACE, ID_MAPPING_KEYSPACE, LEFT_RECORD_KEYSPACE,
    PENDING_PROJECTION_KEYSPACE,
};
use crate::metadata::deletion::SeenDelete;
use crate::metadata::{
    GraphLifecycleRecord, GraphPruneRecord, MetadataDeleteRecord, MetadataEventRecord,
    MetadataLifecycleRecord,
};
use crate::row_plan::{PlanRows, Planned, RowPlan};
use crate::shard_records::left_record_key;
use crate::storage_entries::{
    commit_message_entry, create_event_key, create_projection_entries, document_lifecycle_entry,
    document_lifecycle_key, event_log_prefix, graph_lifecycle_entry, graph_lifecycle_key,
    graph_prune_entry, hidden_record_entry, hidden_record_row, logged_event_key,
    logged_event_reads, logged_event_value, metadata_document_key, pending_projection_target,
    registry_delete_entries, shard_manifest_entry, shard_revision_entry, shard_revision_read,
    shard_revision_value, sync_revision_entry,
};
use crate::structs::identity::group_delete::{GroupWriteError, check_group_write};
use crate::structs::identity::realm::RealmId;
use crate::structs::persistent_id::{
    PersistentIdMapping, persistent_id_change, persistent_id_key, persistent_id_target,
    secondary_index_deletes, secondary_index_entries,
};
use crate::structs::placement::binding_directory::BindingError;
use crate::structs::placement::policy::document::{
    PlacementPolicyDocument, placement_policy_change, placement_policy_target,
};
use crate::structs::placement::record::{DocumentClass, PlacementRef, PlacementScope};
use crate::structs::storage::metadata_registry::MetadataRegistryRecord;
use crate::structured_id::MetaResourceId;
use crate::types::{Key, KeySpace, Value};
use crate::user::id::UserId;

/// A row to write: key space, key and value.
pub type Row = (KeySpace, Key, Value);

/// Asks at once for the rows that fence and place `record`, so a run over many records does not
/// replay for each kind of row.
pub fn want_fences(rows: &mut PlanRows, record: &MetadataRegistryRecord) {
    let realm_id = record.realm_id;
    let config = DocumentTarget::RealmConfig { realm_id };
    let lifecycle = document_lifecycle_key(record.document_id);
    rows.want(DOCUMENT_LIFECYCLE_KEYSPACE, lifecycle);
    rows.want(
        GRAPH_LIFECYCLE_KEYSPACE,
        graph_lifecycle_key(&record.graph_iri),
    );
    rows.want(GROUP_DELETE_KEYSPACE, record.group_id.to_bytes().to_vec());
    rows.want(config.storage_keyspace(), config.storage_key());
}

/// Whether the group is deleted for good; a change to one whose deletion is pending waits.
pub fn group_fence(rows: &mut PlanRows, group_id: Ulid) -> Step<bool> {
    let value = rows.read(GROUP_DELETE_KEYSPACE, group_id.to_bytes().to_vec())?;
    match check_group_write(value.as_deref()) {
        Ok(()) => Ok(false),
        Err(GroupWriteError::Frozen) => {
            Err(ApplyError::Deferred("group deletion is pending".to_string()).into())
        }
        Err(GroupWriteError::Deleted) => Ok(true),
        Err(error) => Err(ApplyError::Storage(crate::errors::StorageError::ReadError(
            error.to_string(),
        ))
        .into()),
    }
}

/// Stores a graph tombstone that a stored document delete covers; the output tells if it landed.
#[derive(Clone, Debug, PartialEq)]
pub struct GraphLifecyclePlan {
    pub record: GraphLifecycleRecord,
    pub primary_bytes: Vec<u8>,
}

impl RowPlan for GraphLifecyclePlan {
    type Output = bool;
    type Error = ApplyError;

    fn plan(&self, rows: &mut PlanRows) -> Step<Planned<bool>> {
        let record = &self.record;
        if !record.is_final() {
            return Ok(Planned::output(false));
        }
        let (space, key, _) = graph_lifecycle_entry(record).map_err(invalid)?;
        let Some(delete) = delete_record(rows, record.document_id)? else {
            return Ok(Planned::output(false));
        };
        if !delete.covers_graph(record) {
            return Ok(Planned::output(false));
        }
        let deletes = registry_cleanup(rows, &delete)?;
        let writes = vec![(space, key, self.primary_bytes.clone().into())];
        Ok(Planned::changes(true, deletes, writes))
    }
}

/// Stores one replicated document lifecycle record; the output tells if anything changed.
#[derive(Clone, Debug, PartialEq)]
pub struct DocumentLifecyclePlan {
    pub record: MetadataLifecycleRecord,
    pub change: DocumentChange,
}

impl RowPlan for DocumentLifecyclePlan {
    type Output = bool;
    type Error = ApplyError;

    fn plan(&self, rows: &mut PlanRows) -> Step<Planned<bool>> {
        let record = &self.record;
        if let MetadataLifecycleRecord::DeleteSeen { delete } = record {
            return seen_delete(rows, delete, &self.change);
        }
        let writes = lifecycle_entries(rows, record, &self.change)?;
        let deletes = match record {
            MetadataLifecycleRecord::Delete { event } => registry_cleanup(rows, event)?,
            _ => Vec::new(),
        };
        if writes.is_none() && deletes.is_empty() {
            return Ok(Planned::output(false));
        }
        let mut changes = Planned::changes(true, deletes, writes.unwrap_or_default());
        if let (Some(mapping), Some(event)) = (record.mapping(), record.upsert()) {
            let plan = PidMappingPlan {
                realm_id: event.record.realm_id,
                incoming: mapping.clone(),
                placement: event.record.placement,
            };
            let entered = plan.plan(rows)?;
            changes.deletes.extend(entered.deletes);
            changes.writes.extend(entered.writes);
        }
        Ok(changes)
    }
}

/// Folds a replicated PID mapping, its sidecar and manifest entry into one monotonic change that
/// never lets an Active row overwrite a Withdrawn tombstone and fences the stamped placement.
#[derive(Clone, Debug, PartialEq)]
pub struct PidMappingPlan {
    pub realm_id: RealmId,
    pub incoming: PersistentIdMapping,
    pub placement: PlacementRef,
}

impl RowPlan for PidMappingPlan {
    type Output = PlacementOutcome<bool>;
    type Error = ApplyError;

    fn plan(&self, rows: &mut PlanRows) -> Step<Planned<PlacementOutcome<bool>>> {
        let incoming = &self.incoming;
        let placement = self.placement;
        rows.want(ID_MAPPING_KEYSPACE, persistent_id_key(incoming.target));
        match derive_placement(rows, self.realm_id, None, incoming.target, placement)? {
            PlacementOutcome::Accepted(_) => {}
            PlacementOutcome::Deferred(dependency) => {
                return Ok(Planned::output(PlacementOutcome::Deferred(dependency)));
            }
            PlacementOutcome::Rejected => return Ok(Planned::output(PlacementOutcome::Rejected)),
        }
        let Some(merged) = pid_merge(rows, incoming)? else {
            return Ok(Planned::output(PlacementOutcome::Accepted(false)));
        };
        let target = persistent_id_target(merged.target);
        let change = persistent_id_change(&merged, placement);
        let mut writes = vec![(
            ID_MAPPING_KEYSPACE,
            ByteView::from(persistent_id_key(merged.target)),
            Value::from(merged.to_bytes().map_err(invalid)?),
        )];
        writes.extend(secondary_index_entries(&merged));
        writes.push(shard_revision_entry(&target, &change).map_err(invalid)?);
        let deletes = secondary_index_deletes(&merged);
        Ok(Planned::changes(
            PlacementOutcome::Accepted(true),
            deletes,
            writes,
        ))
    }
}

/// Stores one replicated policy document. The bucket is derived again from the policy id, and a
/// known id whose definition differs is rejected: one id resolves to exactly one rule.
#[derive(Clone, Debug, PartialEq)]
pub struct PolicyDocumentPlan {
    pub realm_id: RealmId,
    pub incoming: PlacementPolicyDocument,
    pub placement: PlacementRef,
}

impl RowPlan for PolicyDocumentPlan {
    type Output = PlacementOutcome<bool>;
    type Error = ApplyError;

    fn plan(&self, rows: &mut PlanRows) -> Step<Planned<PlacementOutcome<bool>>> {
        let incoming = &self.incoming;
        let placement = self.placement;
        match policy_bucket(rows, self.realm_id, incoming.policy_id(), placement)? {
            PlacementOutcome::Accepted(_) => {}
            PlacementOutcome::Deferred(dependency) => {
                return Ok(Planned::output(PlacementOutcome::Deferred(dependency)));
            }
            PlacementOutcome::Rejected => return Ok(Planned::output(PlacementOutcome::Rejected)),
        }
        let merged = match policy_merge(rows, incoming)? {
            Ok(Some(merged)) => merged,
            Ok(None) => return Ok(Planned::output(PlacementOutcome::Accepted(false))),
            Err(()) => return Ok(Planned::output(PlacementOutcome::Rejected)),
        };
        let target = placement_policy_target(merged.policy_id());
        let change = placement_policy_change(&merged, placement);
        let mut writes = vec![(
            target.storage_keyspace(),
            target.storage_key(),
            Value::from(merged.to_bytes().map_err(invalid)?),
        )];
        writes.extend(revision_entries(&target, &change)?);
        Ok(Planned::changes(
            PlacementOutcome::Accepted(true),
            Vec::new(),
            writes,
        ))
    }
}

/// The revision row of a change and the shard manifest row it implies.
pub fn revision_entries(target: &DocumentTarget, change: &DocumentChange) -> Step<Vec<Row>> {
    let mut entries = vec![sync_revision_entry(target, change).map_err(invalid)?];
    if let Some(entry) = shard_manifest_entry(target, change).map_err(invalid)? {
        entries.push(entry);
    }
    Ok(entries)
}

/// The bucket a policy id must ride, derived from the realm config and compared to its stamp.
pub fn policy_bucket(
    rows: &mut PlanRows,
    realm_id: RealmId,
    policy_id: Ulid,
    placement: PlacementRef,
) -> Step<PlacementOutcome<PlacementRef>> {
    if placement == PlacementRef::NIL || placement.strategy_id.is_nil() {
        return Ok(PlacementOutcome::Rejected);
    }
    let Some(config) = realm_config(rows, realm_id)? else {
        return Ok(PlacementOutcome::Deferred(
            DocumentSyncDependency::RealmConfig(realm_id),
        ));
    };
    if config.realm_id != realm_id {
        return Ok(PlacementOutcome::Rejected);
    }
    Ok(match config.policy_placement(policy_id) {
        Some(derived) if derived == placement => PlacementOutcome::Accepted(derived),
        Some(_) => PlacementOutcome::Rejected,
        None => PlacementOutcome::Deferred(DocumentSyncDependency::PlacementStrategy {
            realm_id,
            strategy_id: placement.strategy_id,
        }),
    })
}

/// `Ok(None)` when the local row absorbs the incoming one, `Err(())` when the id is reused with
/// a different definition.
fn policy_merge(
    rows: &mut PlanRows,
    incoming: &PlacementPolicyDocument,
) -> Step<Result<Option<PlacementPolicyDocument>, ()>> {
    if let Some(group_id) = incoming.policy.owner_group_id
        && group_fence(rows, group_id)?
    {
        return Ok(Ok(None));
    }
    let target = placement_policy_target(incoming.policy_id());
    let Some(local) = rows.read(target.storage_keyspace(), target.storage_key())? else {
        return Ok(Ok(Some(incoming.clone())));
    };
    let mut local = PlacementPolicyDocument::from_bytes(&local).map_err(invalid)?;
    Ok(match local.merge(incoming) {
        Ok(true) => Ok(Some(local)),
        Ok(false) => Ok(None),
        Err(_) => Err(()),
    })
}

/// `None` when the local row absorbs the incoming one.
fn pid_merge(
    rows: &mut PlanRows,
    incoming: &PersistentIdMapping,
) -> Step<Option<PersistentIdMapping>> {
    let key = ByteView::from(persistent_id_key(incoming.target));
    let Some(local) = rows.read(ID_MAPPING_KEYSPACE, key)? else {
        return Ok(Some(incoming.clone()));
    };
    let mut local = PersistentIdMapping::from_bytes(&local).map_err(invalid)?;
    Ok(local.merge(incoming).then_some(local))
}

fn lifecycle_entries(
    rows: &mut PlanRows,
    record: &MetadataLifecycleRecord,
    change: &DocumentChange,
) -> Step<Option<Vec<Row>>> {
    let target = DocumentTarget::MetadataDocumentLifecycle {
        document_id: record.document_id(),
    };
    // One lifecycle target carries every event: an older concurrent upsert still belongs in
    // the event log, but never moves the lifecycle revision back.
    let stale = lifecycle_stale(rows, &target, change)?;
    let revision = shard_revision_entry(&target, change).map_err(invalid)?;
    let revision = (!stale).then_some(revision);
    if let Some(event) = record.upsert() {
        validate_metadata_event(event)?;
        if create_fence(rows, event)? {
            return Ok(None);
        }
        let accepted = accepted_create(rows, event.record.document_id)?;
        if let Some(accepted) = accepted.as_ref() {
            validate_metadata_event(accepted)?;
        }
        if event.is_create() {
            if accepted
                .as_ref()
                .is_some_and(|accepted| !same_create_event(accepted, event))
            {
                return Ok(None);
            }
        } else if accepted.as_ref().is_none_or(|accepted| {
            !accepted.is_create() || !accepted.record.same_identity(&event.record)
        }) {
            return Ok(None);
        }
    }
    if let Some(event) = record.upsert()
        && stale
        && event_logged(rows, event)?
    {
        return Ok(None);
    }
    let mut entries = match record {
        MetadataLifecycleRecord::Upsert { event }
        | MetadataLifecycleRecord::UpsertWithMessage { event, .. }
        | MetadataLifecycleRecord::Create { event, .. } => {
            let mut entries = create_projection_entries(event).map_err(invalid)?;
            if let Some(message) = record.message() {
                entries.push(commit_message_entry(event, message).map_err(invalid)?);
            }
            entries
        }
        // The revision of a newer change never holds a deletion back.
        MetadataLifecycleRecord::Delete { event } => {
            let stored = delete_record(rows, record.document_id())?;
            match stored.is_some_and(|stored| stored.order() >= event.order()) {
                true => Vec::new(),
                false => document_delete_entries(event, rows.now_ms())?,
            }
        }
        MetadataLifecycleRecord::DeleteSeen { .. } => Vec::new(),
    };
    entries.extend(revision);
    Ok((!entries.is_empty()).then_some(entries))
}

/// Adds a deletion to the stored ones, and hides the document unless the accepted changes overrule
/// them. A final deletion stays as it is.
fn seen_delete(
    rows: &mut PlanRows,
    delete: &SeenDelete,
    change: &DocumentChange,
) -> Step<Planned<bool>> {
    let document_id = delete.newest.tombstone.document_id;
    let target = DocumentTarget::MetadataDocumentLifecycle { document_id };
    let mark = graph_record(rows, &delete.newest.tombstone.graph_iri)?;
    let (mut deletes, mut writes) = (Vec::new(), Vec::new());
    if !lifecycle_stale(rows, &target, change)? {
        writes.push(shard_revision_entry(&target, change).map_err(invalid)?);
    }
    let merged = match stored_deletion(rows, document_id)? {
        Some(MetadataLifecycleRecord::DeleteSeen { delete: stored }) => {
            let mut merged = stored.clone();
            merged.merge(delete);
            (merged != stored).then_some(*merged)
        }
        Some(_) => None,
        None => (!mark.as_ref().is_some_and(|mark| mark.is_final())).then(|| delete.clone()),
    };
    if let Some(merged) = merged {
        if mark.is_some() || !is_kept(rows, document_id, &merged, &[])? {
            let record = aside_record(rows, document_id, &change.placement, &mut deletes)?;
            let hidden = hide_entries(&merged, record.as_ref()).map_err(invalid)?;
            deletes.extend(hidden.deletes);
            writes.extend(hidden.writes);
        }
        let delete = Box::new(merged);
        let row = document_lifecycle_entry(&MetadataLifecycleRecord::DeleteSeen { delete });
        writes.push(row.map_err(invalid)?);
    }
    Ok(Planned::changes(!writes.is_empty(), deletes, writes))
}

/// Whether the accepted changes keep the document, with the `new` ones that are not in the log yet.
fn is_kept(
    rows: &mut PlanRows,
    document_id: Ulid,
    delete: &SeenDelete,
    new: &[&MetadataEventRecord],
) -> Step<bool> {
    let log = accepted_events(rows, document_id)?;
    Ok(delete.is_overruled(log.iter().chain(new.iter().copied())))
}

/// The event log of a document.
pub fn accepted_events(rows: &mut PlanRows, document_id: Ulid) -> Step<Vec<MetadataEventRecord>> {
    let log = rows.scan(EVENT_LOG_KEYSPACE, Some(event_log_prefix(document_id)))?;
    let log = log.iter().map(|(_, event)| postcard::from_bytes(event));
    Ok(log.collect::<Result<_, _>>().map_err(invalid)?)
}

/// The registry record of a document that is hidden now: its entry, or the one that lies aside since
/// this node left the shard, which goes to `deletes`.
fn aside_record(
    rows: &mut PlanRows,
    document_id: Ulid,
    placement: &PlacementRef,
    deletes: &mut Vec<(KeySpace, Key)>,
) -> Step<Option<MetadataRegistryRecord>> {
    let entry = rows.read(DOCUMENT_INDEX_KEYSPACE, metadata_document_key(document_id))?;
    let left = left_record_key(placement, document_id);
    let left_record = rows.read(LEFT_RECORD_KEYSPACE, left.clone())?;
    deletes.extend(
        left_record
            .is_some()
            .then_some((LEFT_RECORD_KEYSPACE, left)),
    );
    let record = entry.or(left_record);
    let record = record.map(|record| postcard::from_bytes(&record));
    Ok(record.transpose().map_err(invalid)?)
}

/// The rows that hide a document: its mark, and its registry record moves out of all lists.
pub fn hide_entries(
    delete: &SeenDelete,
    record: Option<&MetadataRegistryRecord>,
) -> Result<Planned<()>, ConversionError> {
    let mark = delete.newest.tombstone.clone().hidden();
    let mut writes = vec![graph_lifecycle_entry(&mark)?];
    writes.extend(record.map(hidden_record_entry).transpose()?);
    let deletes = record.map(registry_delete_entries).unwrap_or_default();
    Ok(Planned::changes((), deletes, writes))
}

/// What a hidden document left aside on this node.
#[derive(Debug, Default, PartialEq)]
pub struct Returned {
    /// Its registry record; none while its create is not projected yet.
    pub record: Option<MetadataRegistryRecord>,
    /// Who deleted it here, by the event of the deletion.
    pub authors: Vec<(Ulid, UserId)>,
}

/// What comes back of a hidden document once `event`, those `accepted` before it in the same
/// transaction and the log overrule its deletions, and the rows that go for it. The record is closed
/// while a change that closes it waits for its projection, as nobody new may read it until then.
pub fn returned_record(
    rows: &mut PlanRows,
    event: &MetadataEventRecord,
    accepted: &[(DocumentTarget, MetadataEventRecord)],
) -> Step<Planned<Returned>> {
    let document_id = event.record.document_id;
    let is_hidden = graph_record(rows, &event.record.graph_iri)?.is_some();
    let kept = match stored_deletion(rows, document_id)? {
        // A change that each deletion had seen decides nothing, so the log is not read for it.
        Some(MetadataLifecycleRecord::DeleteSeen { delete })
            if is_hidden && delete.seen.values().any(|seen| seen.misses(event)) =>
        {
            let accepted = accepted.iter().map(|(_, accepted)| accepted);
            let accepted = accepted.filter(|event| event.record.document_id == document_id);
            let new: Vec<_> = accepted.chain([event]).collect();
            is_kept(rows, document_id, &delete, &new)?
        }
        _ => false,
    };
    if !kept {
        return Ok(Planned::output(Returned::default()));
    }
    let mark = graph_lifecycle_key(&event.record.graph_iri);
    let mut deletes = vec![(GRAPH_LIFECYCLE_KEYSPACE, mark)];
    let mut returned = Returned::default();
    let (space, prefix) = hidden_record_row(document_id);
    for (key, value) in rows.scan(space, Some(prefix))? {
        match pending_projection_target(&key) {
            Some((_, deletion)) => {
                let user_id = postcard::from_bytes(&value).map_err(invalid)?;
                returned.authors.push((deletion, user_id));
            }
            None => returned.record = Some(postcard::from_bytes(&value).map_err(invalid)?),
        }
        deletes.push((space, key));
    }
    if let Some(record) = returned.record.as_mut().filter(|record| record.public) {
        record.public = !closing_waits(rows, document_id)?;
    }
    Ok(Planned::changes(returned, deletes, Vec::new()))
}

/// Whether an accepted change that closes the document is not projected yet.
fn closing_waits(rows: &mut PlanRows, document_id: Ulid) -> Step<bool> {
    let prefix = Key::from(document_id.to_bytes().to_vec());
    let waiting = rows.scan(PENDING_PROJECTION_KEYSPACE, Some(prefix))?;
    let waiting = waiting.iter();
    let waiting: Vec<Ulid> = waiting
        .filter_map(|(key, _)| pending_projection_target(key).map(|(_, event_id)| event_id))
        .collect();
    for event_id in waiting {
        let reads = logged_event_reads(document_id, event_id);
        let mut values = Vec::with_capacity(reads.len());
        for (space, key) in reads {
            values.push(rows.read(space, key)?);
        }
        let event = logged_event_value(event_id, &mut values.into_iter());
        let event = event.map(|event| postcard::from_bytes::<MetadataEventRecord>(&event));
        if (event.transpose().map_err(invalid)?).is_some_and(|event| event.closes()) {
            return Ok(true);
        }
    }
    Ok(false)
}

/// The accepted create event of a document, if any: the first row of its event log.
pub fn accepted_create(
    rows: &mut PlanRows,
    document_id: Ulid,
) -> Step<Option<MetadataEventRecord>> {
    let value = rows.read(EVENT_LOG_KEYSPACE, create_event_key(document_id))?;
    Ok(value
        .map(|value| postcard::from_bytes::<MetadataEventRecord>(&value))
        .transpose()
        .map_err(invalid)?)
}

/// Whether the event log already holds this event.
pub fn event_logged(rows: &mut PlanRows, event: &MetadataEventRecord) -> Step<bool> {
    if event.is_create() {
        let accepted = accepted_create(rows, event.record.document_id)?;
        return Ok(accepted.is_some_and(|accepted| accepted.event_id == event.event_id));
    }
    let key = logged_event_key(event);
    Ok(rows.read(EVENT_LOG_KEYSPACE, key)?.is_some())
}

/// Whether the stored revision of `target` is at least as new as `incoming`.
pub fn lifecycle_stale(
    rows: &mut PlanRows,
    target: &DocumentTarget,
    incoming: &DocumentChange,
) -> Step<bool> {
    let (space, key) = shard_revision_read(target, &incoming.placement);
    let Some(value) = rows.read(space, key)? else {
        return Ok(false);
    };
    let local = shard_revision_value(space, &value).map_err(invalid)?;
    Ok(incoming.current <= local)
}

pub fn validate_metadata_event(event: &MetadataEventRecord) -> Result<(), ApplyError> {
    if !event.record.identity_valid()
        || event.record.last_event_id != event.event_id
        || event.is_create() && event.record.establishing_event_id != event.event_id
    {
        return Err(ApplyError::Invalid(
            "replicated metadata event has inconsistent event identity".to_string(),
        ));
    }
    Ok(())
}

pub fn same_create_event(accepted: &MetadataEventRecord, incoming: &MetadataEventRecord) -> bool {
    accepted.event_id == incoming.event_id
        && accepted.record.same_identity(&incoming.record)
        && accepted.record.public == incoming.record.public
        && accepted.record.updated_at_ms == incoming.record.updated_at_ms
        && accepted.record.last_event_id == incoming.record.last_event_id
        && accepted.user_id == incoming.user_id
        && accepted.node_id == incoming.node_id
        && accepted.payload == incoming.payload
        && accepted.occurred_at_ms == incoming.occurred_at_ms
}

fn graph_record(rows: &mut PlanRows, graph_iri: &str) -> Step<Option<GraphLifecycleRecord>> {
    let Some(value) = rows.read(GRAPH_LIFECYCLE_KEYSPACE, graph_lifecycle_key(graph_iri))? else {
        return Ok(None);
    };
    Ok(Some(postcard::from_bytes(&value).map_err(invalid)?))
}

/// The stored deletion of a document that is final, whatever change comes before or after it.
pub fn delete_record(rows: &mut PlanRows, document_id: Ulid) -> Step<Option<MetadataDeleteRecord>> {
    Ok(match stored_deletion(rows, document_id)? {
        Some(MetadataLifecycleRecord::Delete { event }) => Some(event),
        _ => None,
    })
}

/// The stored deletion of a document, final or with what was seen; the row of a live one is none.
fn stored_deletion(
    rows: &mut PlanRows,
    document_id: Ulid,
) -> Step<Option<MetadataLifecycleRecord>> {
    let key = document_lifecycle_key(document_id);
    let value = rows.read(DOCUMENT_LIFECYCLE_KEYSPACE, key)?;
    let record = value.map(|value| postcard::from_bytes::<MetadataLifecycleRecord>(&value));
    let record = record.transpose().map_err(invalid)?;
    Ok(record.filter(|record| record.deletion().is_some()))
}

/// Whether a stored delete, a graph tombstone or the deletion of its group fences this event out.
pub fn create_fence(rows: &mut PlanRows, event: &MetadataEventRecord) -> Step<bool> {
    Ok(record_fenced(rows, &event.record)? || group_fence(rows, event.record.group_id)?)
}

/// Whether a final deletion fences this registry record out.
pub fn record_fenced(rows: &mut PlanRows, record: &MetadataRegistryRecord) -> Step<bool> {
    Ok(delete_record(rows, record.document_id)?.is_some()
        || graph_record(rows, &record.graph_iri)?.is_some_and(|record| record.is_final()))
}

/// Whether the document of this registry record is hidden.
pub fn record_hidden(rows: &mut PlanRows, record: &MetadataRegistryRecord) -> Step<bool> {
    let mark = graph_record(rows, &record.graph_iri)?;
    Ok(mark.is_some_and(|mark| !mark.is_final()))
}

fn registry_cleanup(
    rows: &mut PlanRows,
    delete: &MetadataDeleteRecord,
) -> Step<Vec<(KeySpace, Key)>> {
    let target = DocumentTarget::MetadataRegistry {
        group_id: delete.tombstone.group_id,
        document_id: delete.tombstone.document_id,
    };
    let (space, prefix) = hidden_record_row(delete.tombstone.document_id);
    let aside = rows.scan(space, Some(prefix))?.into_iter();
    let mut deletes: Vec<_> = aside.map(|(key, _)| (space, key)).collect();
    // A missing registry row means cleanup already ran; an equal delete replay stays a no-op.
    if let Some(value) = rows.read(target.storage_keyspace(), target.storage_key())? {
        let record: MetadataRegistryRecord = postcard::from_bytes(&value).map_err(invalid)?;
        deletes.extend(registry_delete_entries(&record));
    }
    Ok(deletes)
}

/// Fences a registry record by the placement of its document.
pub fn placement_fence(
    rows: &mut PlanRows,
    record: &MetadataRegistryRecord,
) -> Step<PlacementOutcome<()>> {
    Ok(
        match derive_placement(
            rows,
            record.realm_id,
            Some(record.group_id),
            record.document_id,
            record.placement,
        )? {
            PlacementOutcome::Accepted(_) => PlacementOutcome::Accepted(()),
            PlacementOutcome::Deferred(dependency) => PlacementOutcome::Deferred(dependency),
            PlacementOutcome::Rejected => PlacementOutcome::Rejected,
        },
    )
}

/// The placement a structured metadata id must ride, derived from the realm config and compared
/// with the publisher's stamp. `group_id` is compared only when known.
pub fn derive_placement(
    rows: &mut PlanRows,
    realm_id: RealmId,
    group_id: Option<Ulid>,
    document_id: Ulid,
    placement: PlacementRef,
) -> Step<PlacementOutcome<PlacementRef>> {
    let dependency = DocumentSyncDependency::PlacementStrategy {
        realm_id,
        strategy_id: placement.strategy_id,
    };
    if placement == PlacementRef::NIL || placement.strategy_id.is_nil() {
        return Ok(PlacementOutcome::Rejected);
    }
    let Some(config) = shared_config(rows, realm_id)? else {
        return Ok(PlacementOutcome::Deferred(
            DocumentSyncDependency::RealmConfig(realm_id),
        ));
    };
    if config.realm_id != realm_id {
        return Ok(PlacementOutcome::Rejected);
    }
    let Ok(id) = MetaResourceId::from_bytes(document_id.to_bytes()) else {
        return Ok(PlacementOutcome::Rejected);
    };
    let resolved = match rows
        .binding_directory(&config)
        .resolve_id(&id, |strategy_id| {
            config
                .strategy(&strategy_id)
                .and_then(|strategy| u16::try_from(strategy.shard_count).ok())
        }) {
        Ok(resolved) => resolved,
        Err(BindingError::UnknownStrategy(_)) => {
            return Ok(PlacementOutcome::Deferred(dependency));
        }
        Err(BindingError::Unknown(_)) => {
            return Ok(PlacementOutcome::Deferred(
                DocumentSyncDependency::RealmConfig(realm_id),
            ));
        }
        Err(BindingError::Conflicted(_) | BindingError::OutOfRange(_)) => {
            return Ok(PlacementOutcome::Rejected);
        }
    };
    let scope_matches = match resolved.scope {
        PlacementScope::Realm(scope_realm) => scope_realm == realm_id,
        PlacementScope::Group(scope_group) => group_id.is_none_or(|group| scope_group == group),
    };
    let derived = PlacementRef {
        strategy_id: resolved.strategy_id,
        shard: u32::from(resolved.bucket.get()),
    };
    if resolved.document_class != DocumentClass::Metadata || !scope_matches || derived != placement
    {
        return Ok(PlacementOutcome::Rejected);
    }
    Ok(PlacementOutcome::Accepted(derived))
}

/// The rows a document delete writes: its lifecycle, the graph tombstone and the prune job.
pub fn document_delete_entries(
    record: &MetadataDeleteRecord,
    now_ms: u64,
) -> Result<Vec<Row>, ApplyError> {
    let lifecycle = MetadataLifecycleRecord::Delete {
        event: record.clone(),
    };
    let mut entries = vec![
        document_lifecycle_entry(&lifecycle).map_err(invalid)?,
        graph_lifecycle_entry(&record.tombstone).map_err(invalid)?,
    ];
    if record.tombstone.is_final() {
        let job = GraphPruneRecord::new(record.tombstone.graph_iri.clone(), now_ms);
        entries.push(graph_prune_entry(&job).map_err(invalid)?);
    }
    Ok(entries)
}
