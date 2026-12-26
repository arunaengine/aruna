//! Builds the keys and values that records use in each keyspace, and parses them back.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use byteview::ByteView;
use ulid::Ulid;

use crate::admin_documents::AdminDocumentTarget;
use crate::document::{
    DocumentChange, DocumentChangeKind, DocumentSyncConflict, DocumentSyncRevision, DocumentTarget,
    ShardManifestEntry,
};
use crate::errors::ConversionError;
use crate::id::NodeId;
use crate::keyspaces::{
    COMMIT_MESSAGE_KEYSPACE, DEAD_LETTER_KEYSPACE, DOCUMENT_CONFLICT_KEYSPACE,
    DOCUMENT_INDEX_KEYSPACE, DOCUMENT_JOB_KEYSPACE, DOCUMENT_LIFECYCLE_KEYSPACE,
    DOCUMENT_STATE_KEYSPACE, EVENT_LOG_KEYSPACE, EVENT_SIZE_KEYSPACE, GRAPH_LIFECYCLE_KEYSPACE,
    GROUP_UPDATED_KEYSPACE, HIDDEN_RECORD_KEYSPACE, IRI_INDEX_KEYSPACE,
    MATERIALIZATION_JOB_KEYSPACE, MATERIALIZATION_STATUS_KEYSPACE, METADATA_INDEX_KEYSPACE,
    NOTIFICATION_INBOX_KEYSPACE, NOTIFICATION_OUTBOX_KEYSPACE, PATH_CLAIM_KEYSPACE,
    PENDING_PROJECTION_KEYSPACE, PRUNE_INDEX_KEYSPACE, PRUNE_JOB_KEYSPACE, RECENT_INDEX_KEYSPACE,
    SHARD_MANIFEST_KEYSPACE, SUBJECT_INDEX_KEYSPACE, SYNC_CONFLICT_KEYSPACE,
    SYNC_REVISION_KEYSPACE, VALIDATION_STATUS_KEYSPACE, WATCH_SUBSCRIPTIONS_KEYSPACE,
};
use crate::metadata::{
    DeadLetterRecord, EventSize, GraphLifecycleRecord, GraphPruneRecord, IriIndexRecord,
    MaterializationStatusRecord, MetadataDeleteRecord, MetadataEventRecord,
    MetadataLifecycleRecord, MetadataMaterializationRecord, ProfileValidationStatus,
};
use crate::reducer::{AdminConflict, AdminDocumentState};
use crate::structs::execution::notification::{
    NotificationOutboxRecord, NotificationRecord, notification_inbox_key, notification_outbox_key,
    notification_prune_key,
};
use crate::structs::execution::notification_watch::{WatchSubscription, watch_subscription_key};
use crate::structs::identity::realm::RealmId;
use crate::structs::identity::user::User;
use crate::structs::placement::record::{PLACEMENT_EPOCH_PAD, PlacementRef};
use crate::structs::storage::metadata_registry::MetadataRegistryRecord;
use crate::types::{GroupId, Key, KeySpace, Value};
use crate::user::id::UserId;

pub fn subject_index_key(subject_id: &str) -> Key {
    ByteView::from(subject_id.as_bytes().to_vec())
}

pub fn subject_index_value(user_id: UserId) -> Value {
    ByteView::from(user_id.to_storage_key())
}

pub fn subject_index_writes(user: &User) -> Vec<(KeySpace, Key, Value)> {
    user.subject_ids
        .iter()
        .map(|subject_id| {
            (
                SUBJECT_INDEX_KEYSPACE,
                subject_index_key(subject_id),
                subject_index_value(user.user_id),
            )
        })
        .collect()
}

pub fn stale_subject_deletes(
    previous: Option<&User>,
    current: Option<&User>,
) -> Vec<(KeySpace, Key)> {
    let Some(previous) = previous else {
        return Vec::new();
    };
    previous
        .subject_ids
        .iter()
        .filter(|subject_id| {
            current
                .map(|user| !user.subject_ids.contains(*subject_id))
                .unwrap_or(true)
        })
        .map(|subject_id| (SUBJECT_INDEX_KEYSPACE, subject_index_key(subject_id)))
        .collect()
}

pub fn metadata_registry_key(group_id: GroupId, document_id: Ulid) -> Key {
    let mut bytes = Vec::with_capacity(32);
    bytes.extend_from_slice(&group_id.to_bytes());
    bytes.extend_from_slice(&document_id.to_bytes());
    ByteView::from(bytes)
}

/// `group_id || updated_at_ms (big-endian) || document_id`.
pub fn group_updated_key(group_id: GroupId, updated_at_ms: u64, document_id: Ulid) -> Key {
    let mut bytes = Vec::with_capacity(40);
    bytes.extend_from_slice(&group_id.to_bytes());
    bytes.extend_from_slice(&updated_at_ms.to_be_bytes());
    bytes.extend_from_slice(&document_id.to_bytes());
    ByteView::from(bytes)
}

/// The group, time and document of a [`group_updated_key`].
pub fn parse_group_updated(key: &[u8]) -> Result<(GroupId, u64, Ulid), ConversionError> {
    let key: &[u8; 40] = key.try_into()?;
    let updated_at_ms = u64::from_be_bytes(key[16..24].try_into()?);
    let document_id = Ulid::from_bytes(key[24..].try_into()?);
    Ok((
        Ulid::from_bytes(key[..16].try_into()?),
        updated_at_ms,
        document_id,
    ))
}

/// `updated_at_ms (big-endian) || document_id`.
pub fn recent_index_key(updated_at_ms: u64, document_id: Ulid) -> Key {
    let mut bytes = Vec::with_capacity(24);
    bytes.extend_from_slice(&updated_at_ms.to_be_bytes());
    bytes.extend_from_slice(&document_id.to_bytes());
    ByteView::from(bytes)
}

/// The time and document of a [`recent_index_key`].
pub fn parse_recent_key(key: &[u8]) -> Result<(u64, Ulid), ConversionError> {
    let key: &[u8; 24] = key.try_into()?;
    let updated_at_ms = u64::from_be_bytes(key[..8].try_into()?);
    Ok((updated_at_ms, Ulid::from_bytes(key[8..].try_into()?)))
}

/// The value of a [`group_updated_key`] row: whether everybody may read the record, and its shard.
fn group_updated_value(record: &MetadataRegistryRecord) -> Value {
    let mut bytes = Vec::with_capacity(21);
    bytes.push(u8::from(record.public));
    bytes.extend_from_slice(&record.placement.strategy_id.to_bytes());
    bytes.extend_from_slice(&record.placement.shard.to_be_bytes());
    ByteView::from(bytes)
}

/// Whether everybody may read the record of a [`group_updated_key`] row, and its shard.
pub fn parse_updated_value(value: &[u8]) -> Result<(bool, PlacementRef), ConversionError> {
    let bytes: [u8; 21] = value.try_into()?;
    let [public, place @ ..] = bytes;
    let (strategy_id, shard) = place.split_at(16);
    let placement = PlacementRef {
        strategy_id: Ulid::from_bytes(strategy_id.try_into()?),
        shard: u32::from_be_bytes(shard.try_into()?),
    };
    Ok((public != 0, placement))
}

/// The start of the rows that claim the normalized `document_path` in a group: the zero byte
/// parts them from longer paths.
pub fn path_claim_prefix(group_id: GroupId, document_path: &str) -> Vec<u8> {
    [&group_id.to_bytes()[..], document_path.as_bytes(), &[0]].concat()
}

/// The claim a record makes on its path; the value is the event that made it.
pub fn path_claim_entry(record: &MetadataRegistryRecord) -> (KeySpace, Key, Value) {
    let event_id = record.establishing_event_id.to_bytes().to_vec();
    (PATH_CLAIM_KEYSPACE, path_claim_key(record), event_id.into())
}

fn path_claim_key(record: &MetadataRegistryRecord) -> Key {
    let mut bytes = path_claim_prefix(record.group_id, &record.document_path);
    bytes.extend_from_slice(&record.document_id.to_bytes());
    ByteView::from(bytes)
}

/// One row of the claims index.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct PathClaim<'a> {
    pub document_path: &'a str,
    pub document_id: Ulid,
    pub event_id: Ulid,
}

/// Reads a row of [`path_claim_entry`].
pub fn parse_path_claim<'a>(
    (key, value): (&'a [u8], &[u8]),
) -> Result<PathClaim<'a>, ConversionError> {
    let invalid = || ConversionError::InvalidLength(format!("a path claim of {} bytes", key.len()));
    let (rest, document_id) = key.split_last_chunk::<16>().ok_or_else(invalid)?;
    let path = rest.get(16..).and_then(|path| path.strip_suffix(&[0]));
    Ok(PathClaim {
        document_path: std::str::from_utf8(path.ok_or_else(invalid)?).map_err(|_| invalid())?,
        document_id: Ulid::from_bytes(*document_id),
        event_id: Ulid::from_bytes(value.try_into()?),
    })
}

pub fn metadata_registry_prefix(group_id: GroupId) -> Key {
    ByteView::from(group_id.to_bytes().to_vec())
}

pub fn metadata_document_key(document_id: Ulid) -> Key {
    ByteView::from(document_id.to_bytes().to_vec())
}

/// Prefix of the IRI index rows that name `object_iri`, under any predicate.
pub fn iri_object_prefix(object_iri: &str) -> Key {
    ByteView::from(blake3::hash(object_iri.as_bytes()).as_bytes().to_vec())
}

/// Prefix of the IRI index rows that name `object_iri` under `predicate_iri`: object first.
pub fn iri_reference_prefix(predicate_iri: &str, object_iri: &str) -> Key {
    let mut bytes = Vec::with_capacity(64);
    bytes.extend_from_slice(blake3::hash(object_iri.as_bytes()).as_bytes());
    bytes.extend_from_slice(blake3::hash(predicate_iri.as_bytes()).as_bytes());
    ByteView::from(bytes)
}

/// One row per object, predicate and document; the document cursor lives in the value.
pub fn iri_reference_key(predicate_iri: &str, object_iri: &str, document_id: Ulid) -> Key {
    let mut bytes = iri_reference_prefix(predicate_iri, object_iri)
        .as_ref()
        .to_vec();
    bytes.extend_from_slice(&document_id.to_bytes());
    ByteView::from(bytes)
}

/// Document id at the end of an IRI index key, or `None` when the key is not the expected
/// 80-byte layout.
pub fn iri_reference_document(key: &[u8]) -> Option<Ulid> {
    let bytes: [u8; 16] = key.get(64..)?.try_into().ok()?;
    Some(Ulid::from_bytes(bytes))
}

pub fn graph_lifecycle_key(graph_iri: &str) -> Key {
    ByteView::from(blake3::hash(graph_iri.as_bytes()).as_bytes().to_vec())
}

pub fn document_lifecycle_key(document_id: Ulid) -> Key {
    ByteView::from(document_id.to_bytes().to_vec())
}

pub fn event_log_prefix(document_id: Ulid) -> Key {
    ByteView::from(document_id.to_bytes().to_vec())
}

/// The log key of a document's create event. A document accepts one create, so its key names the
/// document alone: a lookup without the event id finds it, and it sorts before all later events.
pub fn create_event_key(document_id: Ulid) -> Key {
    event_log_prefix(document_id)
}

/// The key of one event of a document: its log row, unless it is the create, and its side rows.
pub fn document_event_key(document_id: Ulid, event_id: Ulid) -> Key {
    let mut bytes = Vec::with_capacity(32);
    bytes.extend_from_slice(&document_id.to_bytes());
    bytes.extend_from_slice(&event_id.to_bytes());
    ByteView::from(bytes)
}

/// The key the event log holds `event` under.
pub fn logged_event_key(event: &MetadataEventRecord) -> Key {
    let document_id = event.record.document_id;
    match event.is_create() {
        true => create_event_key(document_id),
        false => document_event_key(document_id, event.event_id),
    }
}

/// The two log rows an event known by its id alone can be in, for [`logged_event_value`].
pub fn logged_event_reads(document_id: Ulid, event_id: Ulid) -> [(KeySpace, Key); 2] {
    [
        document_event_key(document_id, event_id),
        create_event_key(document_id),
    ]
    .map(|key| (EVENT_LOG_KEYSPACE, key))
}

/// Takes the two values of an event's [`logged_event_reads`] and answers the row that holds it.
/// The create row holds another event when it starts with another event id.
pub fn logged_event_value(
    event_id: Ulid,
    values: &mut impl Iterator<Item = Option<Value>>,
) -> Option<Value> {
    let (later, create) = (values.next().flatten(), values.next().flatten());
    let other = |value: &Value| {
        postcard::take_from_bytes::<Ulid>(value).is_ok_and(|(logged, _)| logged != event_id)
    };
    later.or(create.filter(|value| !other(value)))
}

pub fn pending_projection_key(document_id: Ulid, event_id: Ulid) -> Key {
    document_event_key(document_id, event_id)
}

pub fn pending_projection_target(key: &[u8]) -> Option<(Ulid, Ulid)> {
    if key.len() != 32 {
        return None;
    }
    let mut document_id = [0u8; 16];
    document_id.copy_from_slice(&key[..16]);
    let mut event_id = [0u8; 16];
    event_id.copy_from_slice(&key[16..]);
    Some((Ulid::from_bytes(document_id), Ulid::from_bytes(event_id)))
}

pub fn sync_revision_key(target: &DocumentTarget) -> Key {
    sync_sidecar_key(target)
}

pub fn sync_conflict_key(target: &DocumentTarget) -> Key {
    sync_sidecar_key(target)
}

fn sync_sidecar_key(target: &DocumentTarget) -> Key {
    let storage_key = target.storage_key();
    let keyspace = target.storage_keyspace().as_bytes();
    let mut bytes = Vec::with_capacity(keyspace.len() + 1 + storage_key.as_ref().len());
    bytes.extend_from_slice(keyspace);
    bytes.push(0);
    bytes.extend_from_slice(storage_key.as_ref());
    ByteView::from(bytes)
}

pub fn materialization_status_key(document_id: Ulid) -> Key {
    ByteView::from(document_id.to_bytes().to_vec())
}

pub fn profile_validation_key(document_id: Ulid) -> Key {
    ByteView::from(document_id.to_bytes().to_vec())
}

pub fn raw_revision_key(document_id: Ulid) -> Key {
    ByteView::from(document_id.to_bytes().to_vec())
}

pub fn document_job_prefix(document_id: Ulid) -> Key {
    ByteView::from(document_id.to_bytes().to_vec())
}

pub fn document_job_key(document_id: Ulid, event_id: Ulid) -> Key {
    let mut bytes = Vec::with_capacity(32);
    bytes.extend_from_slice(&document_id.to_bytes());
    bytes.extend_from_slice(&event_id.to_bytes());
    ByteView::from(bytes)
}

/// The key of a document's ready Git capture mark: the document, then its capture sequence.
pub fn capture_key(document_id: Ulid, sequence: u64) -> Key {
    let mut bytes = Vec::with_capacity(24);
    bytes.extend_from_slice(&document_id.to_bytes());
    bytes.extend_from_slice(&sequence.to_be_bytes());
    ByteView::from(bytes)
}

pub fn dead_letter_key(document_id: Ulid, event_id: Ulid) -> Key {
    document_job_key(document_id, event_id)
}

pub fn materialization_job_key(record: &MetadataMaterializationRecord) -> Key {
    let mut bytes = Vec::with_capacity(40);
    bytes.extend_from_slice(&record.due_at_ms.to_be_bytes());
    bytes.extend_from_slice(&record.document_id.to_bytes());
    bytes.extend_from_slice(&record.event_id.to_bytes());
    ByteView::from(bytes)
}

pub fn admin_target_key(target: &AdminDocumentTarget) -> Key {
    ByteView::from(admin_target_bytes(target))
}

pub fn reducer_state_key(target: &AdminDocumentTarget) -> Key {
    admin_target_key(target)
}

pub type GroupDeleteEntries = (Vec<(KeySpace, Key)>, Vec<(KeySpace, Key, Value)>);

pub fn group_deletion_entries(
    record: &crate::structs::identity::group_delete::GroupDeleteRecord,
    state: &AdminDocumentState,
) -> Result<GroupDeleteEntries, ConversionError> {
    let group_id = record.plan.group_id;
    let deletes = vec![
        (crate::keyspaces::GROUP_KEYSPACE, group_id.to_bytes().into()),
        (crate::keyspaces::AUTH_KEYSPACE, group_id.to_bytes().into()),
        (
            crate::keyspaces::OWNER_INDEX_KEYSPACE,
            crate::structs::identity::group::owner_group_key(record.plan.owner, group_id).into(),
        ),
    ];
    let writes = vec![
        reducer_state_entry(state)?,
        (
            crate::keyspaces::GROUP_DELETE_KEYSPACE,
            group_id.to_bytes().into(),
            record.to_bytes()?.into(),
        ),
    ];
    Ok((deletes, writes))
}

pub fn reducer_conflict_prefix(target: &AdminDocumentTarget) -> Key {
    admin_target_key(target)
}

pub fn reducer_conflict_key(target: &AdminDocumentTarget, path: &str) -> Key {
    let mut bytes = admin_target_bytes(target);
    bytes.extend_from_slice(path.as_bytes());
    ByteView::from(bytes)
}

fn admin_target_bytes(target: &AdminDocumentTarget) -> Vec<u8> {
    match target {
        AdminDocumentTarget::Group { group_id } => {
            let mut bytes = Vec::with_capacity(17);
            bytes.push(b'g');
            bytes.extend_from_slice(&group_id.to_bytes());
            bytes
        }
        AdminDocumentTarget::Realm { realm_id } => {
            let mut bytes = Vec::with_capacity(33);
            bytes.push(b'r');
            bytes.extend_from_slice(realm_id.as_bytes());
            bytes
        }
        AdminDocumentTarget::User { user_id } => {
            let mut bytes = Vec::with_capacity(49);
            bytes.push(b'u');
            bytes.extend_from_slice(&user_id.to_storage_key());
            bytes
        }
        AdminDocumentTarget::RealmConfig { realm_id } => {
            let mut bytes = Vec::with_capacity(33);
            bytes.push(b'c');
            bytes.extend_from_slice(realm_id.as_bytes());
            bytes
        }
        AdminDocumentTarget::Distribution { realm_id, set_id } => {
            let mut bytes = Vec::with_capacity(49);
            bytes.push(b'd');
            bytes.extend_from_slice(realm_id.as_bytes());
            bytes.extend_from_slice(&set_id.to_bytes());
            bytes
        }
    }
}

pub fn graph_prune_key(record: &GraphPruneRecord) -> Key {
    let mut bytes = Vec::with_capacity(40);
    bytes.extend_from_slice(&record.due_at_ms.to_be_bytes());
    bytes.extend_from_slice(blake3::hash(record.graph_iri.as_bytes()).as_bytes());
    ByteView::from(bytes)
}

pub fn metadata_actor_key(document_id: Ulid) -> Key {
    ByteView::from(document_id.to_bytes().to_vec())
}

pub fn metadata_actor_entry(
    actor: &crate::metadata::MetadataActor,
) -> Result<(KeySpace, Key, Value), ConversionError> {
    Ok((
        crate::keyspaces::METADATA_ACTOR_KEYSPACE,
        metadata_actor_key(actor.document_id),
        postcard::to_allocvec(actor)?.into(),
    ))
}

pub fn create_event_entry(
    event: &MetadataEventRecord,
) -> Result<(KeySpace, Key, Value), ConversionError> {
    Ok((
        EVENT_LOG_KEYSPACE,
        logged_event_key(event),
        postcard::to_allocvec(event)?.into(),
    ))
}

/// The event log row of `event` and, unless it is the create, its size row, which are always
/// written together.
pub fn logged_event_entries(
    event: &MetadataEventRecord,
) -> Result<Vec<(KeySpace, Key, Value)>, ConversionError> {
    let log = create_event_entry(event)?;
    if event.is_create() {
        return Ok(vec![log]);
    }
    let size = postcard::to_allocvec(&EventSize::of(event)?)?;
    let size = (EVENT_SIZE_KEYSPACE, log.1.clone(), size.into());
    Ok(vec![log, size])
}

/// The commit message the author of `event` gave for its ARC snapshot.
pub fn commit_message_entry(
    event: &MetadataEventRecord,
    message: &str,
) -> Result<(KeySpace, Key, Value), ConversionError> {
    Ok((
        COMMIT_MESSAGE_KEYSPACE,
        document_event_key(event.record.document_id, event.event_id),
        postcard::to_allocvec(message)?.into(),
    ))
}

pub fn profile_validation_entry(
    status: &ProfileValidationStatus,
) -> Result<(KeySpace, Key, Value), ConversionError> {
    Ok((
        VALIDATION_STATUS_KEYSPACE,
        profile_validation_key(status.document_id),
        postcard::to_allocvec(status)?.into(),
    ))
}

pub fn pending_projection_entry(event: &MetadataEventRecord) -> (KeySpace, Key, Value) {
    (
        PENDING_PROJECTION_KEYSPACE,
        pending_projection_key(event.record.document_id, event.event_id),
        ByteView::from(Vec::new()),
    )
}

pub fn delete_projection_entry(document_id: Ulid, event_id: Ulid) -> (KeySpace, Key) {
    (
        PENDING_PROJECTION_KEYSPACE,
        pending_projection_key(document_id, event_id),
    )
}

pub fn create_projection_entries(
    event: &MetadataEventRecord,
) -> Result<Vec<(KeySpace, Key, Value)>, ConversionError> {
    let mut entries = logged_event_entries(event)?;
    entries.push(pending_projection_entry(event));
    entries.extend(checkpoint_entry(event));
    entries.extend(event.is_create().then(|| path_claim_entry(&event.record)));
    Ok(entries)
}

/// The window marker of a checkpoint event, written wherever the event is logged.
pub fn checkpoint_entry(event: &MetadataEventRecord) -> Option<(KeySpace, Key, Value)> {
    matches!(
        event.payload,
        crate::metadata::MetadataEventPayload::Checkpoint { .. }
    )
    .then(|| {
        (
            crate::keyspaces::METADATA_CHECKPOINT_KEYSPACE,
            document_event_key(event.record.document_id, event.event_id),
            ByteView::from(Vec::new()),
        )
    })
}

pub fn graph_lifecycle_entry(
    record: &GraphLifecycleRecord,
) -> Result<(KeySpace, Key, Value), ConversionError> {
    Ok((
        GRAPH_LIFECYCLE_KEYSPACE,
        graph_lifecycle_key(&record.graph_iri),
        postcard::to_allocvec(record)?.into(),
    ))
}

pub fn document_lifecycle_entry(
    record: &MetadataLifecycleRecord,
) -> Result<(KeySpace, Key, Value), ConversionError> {
    Ok((
        DOCUMENT_LIFECYCLE_KEYSPACE,
        document_lifecycle_key(record.document_id()),
        postcard::to_allocvec(record)?.into(),
    ))
}

pub fn sync_revision_entry(
    target: &DocumentTarget,
    change: &DocumentChange,
) -> Result<(KeySpace, Key, Value), ConversionError> {
    Ok((
        SYNC_REVISION_KEYSPACE,
        sync_revision_key(target),
        postcard::to_allocvec(change)?.into(),
    ))
}

/// Manifest-row key: `strategy(16) ‖ pad(8) ‖ shard(4, be) ‖ per-target sidecar key`. The 28-byte shard
/// prefix isolates one shard's rows on a scan; the sidecar tail (keyspace-discriminated, see
/// [`sync_revision_key`]) keeps two targets sharing a storage key from colliding.
pub fn shard_manifest_key(placement: &PlacementRef, target: &DocumentTarget) -> Key {
    let tail = sync_sidecar_key(target);
    let mut bytes = Vec::with_capacity(28 + tail.as_ref().len());
    bytes.extend_from_slice(&shard_manifest_prefix(placement));
    bytes.extend_from_slice(tail.as_ref());
    ByteView::from(bytes)
}

/// Key of a bucket's write-admission fence: `realm ‖ strategy ‖ shard`. The
/// fence is local state: it admits this node's own writes against its own
/// observation of the bucket's cutover.
pub fn placement_fence_key(realm_id: &RealmId, placement: &PlacementRef) -> Key {
    let mut bytes = Vec::with_capacity(52);
    bytes.extend_from_slice(realm_id.as_bytes());
    bytes.extend_from_slice(&placement.strategy_id.to_bytes());
    bytes.extend_from_slice(&placement.shard.to_be_bytes());
    ByteView::from(bytes)
}

/// The 28-byte shard prefix (`strategy ‖ pad ‖ shard`) a manifest assembly
/// scan iterates.
pub fn shard_manifest_prefix(placement: &PlacementRef) -> Vec<u8> {
    let mut bytes = Vec::with_capacity(28);
    bytes.extend_from_slice(&placement.strategy_id.to_bytes());
    bytes.extend_from_slice(&PLACEMENT_EPOCH_PAD);
    bytes.extend_from_slice(&placement.shard.to_be_bytes());
    bytes
}

/// Manifest row for a shard-classed change: upsert or delete both write the row
/// at `change.current` (a delete leaves a tombstone). `Ok(None)` for shared
/// realm-scoped targets or a NIL placement (no shard governs the change yet).
pub fn shard_manifest_entry(
    target: &DocumentTarget,
    change: &DocumentChange,
) -> Result<Option<(KeySpace, Key, Value)>, ConversionError> {
    if !target.uses_shard_topic() || change.placement == PlacementRef::NIL {
        return Ok(None);
    }
    let entry = ShardManifestEntry {
        target: target.clone(),
        revision: change.current,
    };
    Ok(Some((
        SHARD_MANIFEST_KEYSPACE,
        shard_manifest_key(&change.placement, target),
        postcard::to_allocvec(&entry)?.into(),
    )))
}

/// The one row that holds the newest revision of a metadata document or its persistent id: its
/// entry in the shard manifest, or a sync revision while no shard governs it.
pub fn shard_revision_entry(
    target: &DocumentTarget,
    change: &DocumentChange,
) -> Result<(KeySpace, Key, Value), ConversionError> {
    match shard_manifest_entry(target, change)? {
        Some(entry) => Ok(entry),
        None => sync_revision_entry(target, change),
    }
}

/// The row a [`shard_revision_entry`] of `target` under `placement` is written to.
pub fn shard_revision_read(target: &DocumentTarget, placement: &PlacementRef) -> (KeySpace, Key) {
    match *placement == PlacementRef::NIL || !target.uses_shard_topic() {
        true => (SYNC_REVISION_KEYSPACE, sync_revision_key(target)),
        false => (
            SHARD_MANIFEST_KEYSPACE,
            shard_manifest_key(placement, target),
        ),
    }
}

/// The revision a row of [`shard_revision_read`] holds.
pub fn shard_revision_value(
    space: KeySpace,
    value: &[u8],
) -> Result<DocumentSyncRevision, ConversionError> {
    Ok(match space {
        SHARD_MANIFEST_KEYSPACE => postcard::from_bytes::<ShardManifestEntry>(value)?.revision,
        _ => postcard::from_bytes::<DocumentChange>(value)?.current,
    })
}

pub fn sync_conflict_entry(
    target: &DocumentTarget,
    conflict: &DocumentSyncConflict,
) -> Result<(KeySpace, Key, Value), ConversionError> {
    Ok((
        SYNC_CONFLICT_KEYSPACE,
        sync_conflict_key(target),
        postcard::to_allocvec(conflict)?.into(),
    ))
}

pub fn lifecycle_revision_change(
    record: &MetadataLifecycleRecord,
    delete_actor: NodeId,
    placement: PlacementRef,
) -> DocumentChange {
    let deleted = |event: &MetadataDeleteRecord| DocumentChange {
        base: None,
        current: DocumentSyncRevision {
            generation: event.tombstone.updated_at_ms,
            event_id: event.event_id,
            actor: delete_actor,
            updated_at_ms: event.tombstone.updated_at_ms,
        },
        kind: DocumentChangeKind::Delete,
        placement,
    };
    match record {
        MetadataLifecycleRecord::Upsert { event }
        | MetadataLifecycleRecord::UpsertWithMessage { event, .. }
        | MetadataLifecycleRecord::Create { event, .. } => DocumentChange {
            base: None,
            current: DocumentSyncRevision {
                generation: event.record.updated_at_ms,
                event_id: event.event_id,
                actor: event.node_id,
                updated_at_ms: event.occurred_at_ms,
            },
            kind: DocumentChangeKind::Upsert,
            placement,
        },
        MetadataLifecycleRecord::Delete { event } => deleted(event),
        MetadataLifecycleRecord::DeleteSeen { delete } => deleted(&delete.newest),
    }
}

/// Build the revision carried by a graph lifecycle outbox event. Graph
/// lifecycle records do not own an event id, so the sync event id is supplied
/// by the outbox publisher and becomes the deterministic tie-breaker.
pub fn graph_revision_change(
    record: &GraphLifecycleRecord,
    event_id: Ulid,
    actor: NodeId,
    placement: PlacementRef,
) -> DocumentChange {
    DocumentChange {
        base: None,
        current: DocumentSyncRevision {
            generation: record.updated_at_ms,
            event_id,
            actor,
            updated_at_ms: record.updated_at_ms,
        },
        kind: DocumentChangeKind::Upsert,
        placement,
    }
}

pub fn lifecycle_revision_entry(
    record: &MetadataLifecycleRecord,
    delete_actor: NodeId,
    placement: PlacementRef,
) -> Result<(KeySpace, Key, Value), ConversionError> {
    let target = DocumentTarget::MetadataDocumentLifecycle {
        document_id: record.document_id(),
    };
    let change = lifecycle_revision_change(record, delete_actor, placement);
    shard_revision_entry(&target, &change)
}

pub fn materialization_status_entry(
    record: &MaterializationStatusRecord,
) -> Result<(KeySpace, Key, Value), ConversionError> {
    Ok((
        MATERIALIZATION_STATUS_KEYSPACE,
        materialization_status_key(record.document_id),
        postcard::to_allocvec(record)?.into(),
    ))
}

pub fn iri_reference_entry(
    record: &IriIndexRecord,
) -> Result<(KeySpace, Key, Value), ConversionError> {
    Ok((
        IRI_INDEX_KEYSPACE,
        iri_reference_key(
            &record.predicate_iri,
            &record.object_iri,
            record.document_id,
        ),
        postcard::to_allocvec(record)?.into(),
    ))
}

/// Due-index row for the materialization queue. The value is empty: the sidecar
/// row is authoritative. Both rows MUST be written and deleted in one batch/txn
/// so the index never references a document job that does not exist.
pub fn materialization_job_entry(
    record: &MetadataMaterializationRecord,
) -> Result<(KeySpace, Key, Value), ConversionError> {
    Ok((
        MATERIALIZATION_JOB_KEYSPACE,
        materialization_job_key(record),
        ByteView::from(Vec::new()),
    ))
}

/// Authoritative sidecar row for the materialization queue, paired with the due
/// index row above; the two MUST be written and deleted together.
pub fn document_job_entry(
    record: &MetadataMaterializationRecord,
) -> Result<(KeySpace, Key, Value), ConversionError> {
    Ok((
        DOCUMENT_JOB_KEYSPACE,
        document_job_key(record.document_id, record.event_id),
        postcard::to_allocvec(record)?.into(),
    ))
}

/// Parked job kept for later requeue; the drain rearm loop retries these so a
/// node converges without an operator or a restart.
pub fn dead_letter_entry(
    record: &DeadLetterRecord,
) -> Result<(KeySpace, Key, Value), ConversionError> {
    Ok((
        DEAD_LETTER_KEYSPACE,
        dead_letter_key(record.job.document_id, record.job.event_id),
        postcard::to_allocvec(record)?.into(),
    ))
}

pub fn graph_prune_entry(
    record: &GraphPruneRecord,
) -> Result<(KeySpace, Key, Value), ConversionError> {
    Ok((
        PRUNE_JOB_KEYSPACE,
        graph_prune_key(record),
        postcard::to_allocvec(record)?.into(),
    ))
}

pub fn inbox_write_entries(
    record: &NotificationRecord,
) -> Result<Vec<(KeySpace, Key, Value)>, ConversionError> {
    Ok(vec![
        (
            NOTIFICATION_INBOX_KEYSPACE,
            notification_inbox_key(
                record.recipient,
                record.created_at_ms,
                record.notification_id,
            ),
            record.to_bytes()?.into(),
        ),
        (
            PRUNE_INDEX_KEYSPACE,
            notification_prune_key(record),
            ByteView::from(Vec::new()),
        ),
    ])
}

pub fn inbox_delete_entries(record: &NotificationRecord) -> Vec<(KeySpace, Key)> {
    vec![
        (
            NOTIFICATION_INBOX_KEYSPACE,
            notification_inbox_key(
                record.recipient,
                record.created_at_ms,
                record.notification_id,
            ),
        ),
        (PRUNE_INDEX_KEYSPACE, notification_prune_key(record)),
    ]
}

pub fn inbox_update_entry(
    record: &NotificationRecord,
) -> Result<(KeySpace, Key, Value), ConversionError> {
    Ok((
        NOTIFICATION_INBOX_KEYSPACE,
        notification_inbox_key(
            record.recipient,
            record.created_at_ms,
            record.notification_id,
        ),
        record.to_bytes()?.into(),
    ))
}

pub fn outbox_write_entry(
    record: &NotificationOutboxRecord,
) -> Result<(KeySpace, Key, Value), ConversionError> {
    Ok((
        NOTIFICATION_OUTBOX_KEYSPACE,
        notification_outbox_key(record.outbox_id),
        postcard::to_allocvec(record)?.into(),
    ))
}

pub fn watch_write_entry(
    subscription: &WatchSubscription,
) -> Result<(KeySpace, Key, Value), ConversionError> {
    Ok((
        WATCH_SUBSCRIPTIONS_KEYSPACE,
        watch_subscription_key(subscription.owner, subscription.watch_id),
        subscription.to_bytes()?.into(),
    ))
}

pub fn watch_delete_entry(owner: UserId, watch_id: Ulid) -> (KeySpace, Key) {
    (
        WATCH_SUBSCRIPTIONS_KEYSPACE,
        watch_subscription_key(owner, watch_id),
    )
}

pub fn reducer_state_entry(
    state: &AdminDocumentState,
) -> Result<(KeySpace, Key, Value), ConversionError> {
    Ok((
        DOCUMENT_STATE_KEYSPACE,
        reducer_state_key(&state.target),
        postcard::to_allocvec(state)?.into(),
    ))
}

pub fn conflict_write_entry(
    target: &AdminDocumentTarget,
    conflict: &AdminConflict,
) -> Result<(KeySpace, Key, Value), ConversionError> {
    Ok((
        DOCUMENT_CONFLICT_KEYSPACE,
        reducer_conflict_key(target, &conflict.path),
        postcard::to_allocvec(conflict)?.into(),
    ))
}

pub fn conflict_write_entries(
    state: &AdminDocumentState,
) -> Result<Vec<(KeySpace, Key, Value)>, ConversionError> {
    state
        .conflicts
        .values()
        .map(|conflict| conflict_write_entry(&state.target, conflict))
        .collect()
}

pub fn conflict_delete_entry(target: &AdminDocumentTarget, path: &str) -> (KeySpace, Key) {
    (
        DOCUMENT_CONFLICT_KEYSPACE,
        reducer_conflict_key(target, path),
    )
}

pub fn stale_conflict_deletes(
    previous: Option<&AdminDocumentState>,
    current: Option<&AdminDocumentState>,
) -> Vec<(KeySpace, Key)> {
    let Some(previous) = previous else {
        return Vec::new();
    };
    let current_conflicts = current
        .filter(|state| state.target == previous.target)
        .map(|state| &state.conflicts);

    previous
        .conflicts
        .keys()
        .filter(|path| {
            current_conflicts
                .map(|conflicts| !conflicts.contains_key(*path))
                .unwrap_or(true)
        })
        .map(|path| conflict_delete_entry(&previous.target, path))
        .collect()
}

pub fn registry_write_entries(
    record: &MetadataRegistryRecord,
) -> Result<Vec<(KeySpace, Key, Value)>, ConversionError> {
    let record_bytes: ByteView = postcard::to_allocvec(record)?.into();
    Ok(vec![
        (
            METADATA_INDEX_KEYSPACE,
            metadata_registry_key(record.group_id, record.document_id),
            record_bytes.clone(),
        ),
        (
            DOCUMENT_INDEX_KEYSPACE,
            metadata_document_key(record.document_id),
            record_bytes,
        ),
        group_updated_entry(record),
        recent_index_entry(record),
        path_claim_entry(record),
    ])
}

pub fn registry_delete_entries(record: &MetadataRegistryRecord) -> Vec<(KeySpace, Key)> {
    let group_id = record.group_id;
    let document_id = record.document_id;
    vec![
        (
            METADATA_INDEX_KEYSPACE,
            metadata_registry_key(group_id, document_id),
        ),
        (DOCUMENT_INDEX_KEYSPACE, metadata_document_key(document_id)),
        (
            GROUP_UPDATED_KEYSPACE,
            group_updated_key(group_id, record.updated_at_ms, document_id),
        ),
        (
            RECENT_INDEX_KEYSPACE,
            recent_index_key(record.updated_at_ms, document_id),
        ),
        (PATH_CLAIM_KEYSPACE, path_claim_key(record)),
    ]
}

/// The registry record of a hidden document, which no reader looks for.
pub fn hidden_record_entry(
    record: &MetadataRegistryRecord,
) -> Result<(KeySpace, Key, Value), ConversionError> {
    let (space, key) = hidden_record_row(record.document_id);
    Ok((space, key, postcard::to_allocvec(record)?.into()))
}

pub fn hidden_record_row(document_id: Ulid) -> (KeySpace, Key) {
    (HIDDEN_RECORD_KEYSPACE, metadata_document_key(document_id))
}

/// The rows that find a record by its group, its time and its path.
pub fn registry_index_entries(record: &MetadataRegistryRecord) -> [(KeySpace, Key, Value); 3] {
    [
        group_updated_entry(record),
        recent_index_entry(record),
        path_claim_entry(record),
    ]
}

fn group_updated_entry(record: &MetadataRegistryRecord) -> (KeySpace, Key, Value) {
    let key = group_updated_key(record.group_id, record.updated_at_ms, record.document_id);
    (GROUP_UPDATED_KEYSPACE, key, group_updated_value(record))
}

fn recent_index_entry(record: &MetadataRegistryRecord) -> (KeySpace, Key, Value) {
    let key = recent_index_key(record.updated_at_ms, record.document_id);
    (RECENT_INDEX_KEYSPACE, key, ByteView::from(Vec::new()))
}

/// The index rows of `before` that no longer lead to the record once it is `after`.
pub fn stale_index_deletes(
    before: &MetadataRegistryRecord,
    after: &MetadataRegistryRecord,
) -> Vec<(KeySpace, Key)> {
    let kept = registry_delete_entries(after);
    let mut deletes = registry_delete_entries(before);
    deletes.retain(|row| !kept.contains(row));
    deletes
}

#[cfg(test)]
#[path = "entry_codec_tests.rs"]
mod tests;
