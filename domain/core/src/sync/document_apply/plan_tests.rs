//! Runs every document apply plan over rows held in memory and checks what it decides.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::{BTreeMap, BTreeSet};

use ulid::Ulid;

use super::admin::{AdminOperationPlan, ConfigRunPlan};
use super::batch::ApplyBatchOperation;
use super::create::{CreateBatchOutcome, CreateBatchPlan, CreateEventPlan, PendingCreateApply};
use super::distribution::{DistributionPlan, ReplayForkPlan, RetryParkedPlan};
use super::events::{ApplyEventPlan, ApplyOutcome, PolicyChangePlan, WatchChangePlan};
use super::fixtures::{
    actor, batch_event, check_plan, config_target, config_topic, identity, info_target,
    info_upsert, info_upsert_epoch, node, realm, signature, single_event, snapshot_event,
};
use super::followups::{FollowUpNode, QueuedApply, followup_id, followup_row};
use super::links::LinkPlan;
use super::quarantine::{CursorEvidencePlan, SupersededInfoPlan};
use super::reads::{dependency_available, relay_allowed};
use super::registry::{
    DocumentLifecyclePlan, GraphLifecyclePlan, PidMappingPlan, PolicyDocumentPlan, Row,
};
use super::{ApplyError, PlacementOutcome};
use crate::admin_documents::{AdminDocumentOperation, AdminDocumentTarget, KnownClocks};
use crate::calls::{IoCall, IoResult, Next};
use crate::config_authority::AdminEventValidation;
use crate::deferred_topics::DocumentSyncDependency;
use crate::document::{
    AppliedStep, AppliedSync, DocumentChange, DocumentChangeKind, DocumentEvent,
    DocumentReconcileResult, DocumentSyncRevision, DocumentTarget, order_counter_key,
    order_entry_key,
};
use crate::effects::{Effect, IterStart, StorageEffect};
use crate::events::{Event, StorageEvent};
use crate::id::NodeId;
use crate::keyspaces::{
    APPLIED_OPS_KEYSPACE, APPLIED_ORDER_KEYSPACE, APPLIED_SYNC_KEYSPACE,
    DOCUMENT_LIFECYCLE_KEYSPACE, EVENT_LOG_KEYSPACE, GROUP_DELETE_KEYSPACE, ID_MAPPING_KEYSPACE,
    SHARD_MANIFEST_KEYSPACE, SYNC_REVISION_KEYSPACE,
};
use crate::metadata::{
    GraphLifecycleRecord, MetadataBatchSource, MetadataDeleteRecord, MetadataEventPayload,
    MetadataEventRecord, MetadataLifecycleRecord,
};
use crate::operation::{Operation, TransactionMode};
use crate::row_plan::{PlanOperation, PlanRows, RowPlan};
use crate::storage_entries::{
    create_event_entry, document_lifecycle_key, lifecycle_revision_change, shard_revision_entry,
    sync_revision_key,
};
use crate::structs::execution::job::identity::JobId;
use crate::structs::execution::notification_watch::{
    WatchEventKind, WatchEventMask, WatchInterestDigest, interest_dirty_key,
};
use crate::structs::identity::group_delete::{
    GroupDeletePhase, GroupDeletePlan, GroupDeleteRecord,
};
use crate::structs::identity::realm::{RealmConfigDocument, RealmId};
use crate::structs::persistent_id::{
    PersistentIdMapping, PersistentIdRevision, persistent_id_change, persistent_id_key,
    persistent_id_target,
};
use crate::structs::placement::policy::document::{
    PlacementPolicyDocument, PolicyPublicationClaim,
};
use crate::structs::placement::policy::{PlacementPolicy, PlacementSelector, VerifiedPolicy};
use crate::structs::placement::record::{LabelMatch, METADATA_HANDLE, PlacementRef};
use crate::structs::storage::metadata_registry::MetadataRegistryRecord;
use crate::structs::storage::usage::{NodeUsageSnapshot, UsageCounters, dirty_group_key};
use crate::structs::sync_quarantine::{
    QUARANTINE_MAX_RECORDS, SyncQuarantineIdentity, SyncQuarantineRecord, SyncQuarantineUsage,
    SyncRejection, quarantine_row_entry, quarantine_usage_entry,
};
use crate::structured_id::{BucketId, MetaResourceId, PlacementHandle, StructuredId};
use crate::testing::batch_payload;
use crate::types::{Key, KeySpace, Value};
use crate::user::id::UserId;

pub(super) type Stored = BTreeMap<(KeySpace, Key), Value>;

const NOW_MS: u64 = 5_000;

/// What a plan decided over the stored rows.
#[derive(Debug)]
pub(super) struct Ran<T> {
    pub(super) output: Result<T, ApplyError>,
    pub(super) deletes: Vec<(KeySpace, Key)>,
    pub(super) writes: Vec<Row>,
}

impl<T> Ran<T> {
    fn output(self) -> T
    where
        T: std::fmt::Debug,
    {
        self.output.expect("the plan succeeds")
    }

    fn unchanged(&self) -> bool {
        self.deletes.is_empty() && self.writes.is_empty()
    }
}

fn scan_answer(effect: Effect, stored: &Stored) -> IoResult {
    let Effect::Storage(StorageEffect::Iter {
        key_space,
        prefix,
        start,
        limit,
        ..
    }) = effect
    else {
        panic!("a plan asked for other I/O: {effect:?}");
    };
    let after = |key: &Key| match &start {
        Some(IterStart::After(start)) => key > start,
        Some(IterStart::At(start)) => key >= start,
        None => true,
        Some(other) => panic!("a plan scans forward, not from {other:?}"),
    };
    let values = stored
        .iter()
        .filter(|((space, key), _)| {
            *space == key_space
                && after(key)
                && prefix
                    .as_ref()
                    .is_none_or(|prefix| key.starts_with(prefix.as_ref()))
        })
        .take(limit)
        .map(|((_, key), value)| (key.clone(), value.clone()))
        .collect();
    IoResult::Event(Box::new(Event::Storage(StorageEvent::IterResult {
        values,
        next_start_after: None,
    })))
}

pub(super) fn run<P>(plan: P, stored: &Stored) -> Ran<P::Output>
where
    P: RowPlan<Error = ApplyError>,
    P::Output: PartialEq,
{
    let mut operation = PlanOperation::new(plan);
    operation.stamp(NOW_MS);
    let (mut deletes, mut writes) = (Vec::new(), Vec::new());
    let mut next = operation.first();
    loop {
        let result = match next {
            Err(error) => {
                return Ran {
                    output: Err(error),
                    deletes,
                    writes,
                };
            }
            Ok(Next::Done(output)) => {
                return Ran {
                    output: Ok(output),
                    deletes,
                    writes,
                };
            }
            Ok(Next::Call(IoCall::Read(keys))) => {
                IoResult::Values(keys.iter().map(|key| stored.get(key).cloned()).collect())
            }
            Ok(Next::Call(IoCall::Delete(rows))) => {
                deletes = rows;
                IoResult::Done
            }
            Ok(Next::Call(IoCall::Write(rows))) => {
                writes = rows;
                IoResult::Done
            }
            Ok(Next::Call(IoCall::Effect(effect))) => scan_answer(*effect, stored),
            Ok(other) => panic!("a plan asked for something else: {other:?}"),
        };
        next = operation.next(result);
    }
}

fn nothing() -> Stored {
    Stored::new()
}

fn placed() -> PlacementRef {
    PlacementRef {
        strategy_id: Ulid::from_parts(4, 4),
        shard: 0,
    }
}

fn config_missing<T>() -> PlacementOutcome<T> {
    PlacementOutcome::Deferred(DocumentSyncDependency::RealmConfig(realm()))
}

fn group_id() -> Ulid {
    Ulid::from_parts(5, 5)
}

fn document_id() -> Ulid {
    Ulid::from_parts(6, 6)
}

fn registry_record(placement: PlacementRef) -> MetadataRegistryRecord {
    let path = "datasets/registry";
    MetadataRegistryRecord {
        realm_id: realm(),
        group_id: group_id(),
        document_id: document_id(),
        document_path: path.to_string(),
        graph_iri: MetadataRegistryRecord::graph_iri_for(document_id()),
        public: true,
        permission_path: MetadataRegistryRecord::permission_path_for(
            &realm(),
            group_id(),
            path,
            document_id(),
        ),
        placement,
        holder_node_ids: vec![node()],
        created_at_ms: 1,
        updated_at_ms: 2,
        establishing_event_id: Ulid::from_parts(7, 7),
        last_event_id: Ulid::from_parts(7, 7),
    }
}

fn create_event() -> MetadataEventRecord {
    MetadataEventRecord {
        event_id: Ulid::from_parts(7, 7),
        record: registry_record(placed()),
        user_id: UserId::nil(realm()),
        node_id: node(),
        payload: MetadataEventPayload::RoCrate {
            jsonld: "{}".to_string(),
        },
        occurred_at_ms: 2,
    }
}

fn tombstone(updated_at_ms: u64) -> GraphLifecycleRecord {
    GraphLifecycleRecord::deleted(
        MetadataRegistryRecord::graph_iri_for(document_id()),
        realm(),
        group_id(),
        document_id(),
        updated_at_ms,
    )
}

fn delete_record() -> MetadataDeleteRecord {
    MetadataDeleteRecord {
        event_id: Ulid::from_parts(8, 8),
        tombstone: tombstone(10),
        deleted_after_id: Ulid::from_parts(7, 7),
    }
}

/// Rows that hold the delete of the test document.
fn deleted_document() -> Stored {
    let record = MetadataLifecycleRecord::Delete {
        event: delete_record(),
    };
    Stored::from([(
        (
            DOCUMENT_LIFECYCLE_KEYSPACE,
            document_lifecycle_key(document_id()),
        ),
        Value::from(postcard::to_allocvec(&record).unwrap()),
    )])
}

fn with_row(mut stored: Stored, row: Row) -> Stored {
    stored.insert((row.0, row.1), row.2);
    stored
}

fn change(kind: DocumentChangeKind, placement: PlacementRef) -> DocumentChange {
    DocumentChange {
        base: None,
        current: DocumentSyncRevision {
            generation: 1,
            event_id: Ulid::from_parts(9, 9),
            actor: node(),
            updated_at_ms: 1,
        },
        kind,
        placement,
    }
}

fn revision_row(target: &DocumentTarget, change: &DocumentChange) -> Row {
    (
        SYNC_REVISION_KEYSPACE,
        sync_revision_key(target),
        Value::from(postcard::to_allocvec(change).unwrap()),
    )
}

fn pid_mapping() -> PersistentIdMapping {
    PersistentIdMapping::requested(
        document_id(),
        false,
        UserId::nil(realm()),
        JobId::from_bytes([4; 16]),
        true,
        "/documents/test".to_string(),
        PersistentIdRevision {
            event_id: Ulid::from_parts(9, 9),
            actor: node(),
            occurred_at_ms: 1,
        },
    )
}

fn policy_document() -> PlacementPolicyDocument {
    let policy = PlacementPolicy::new(
        Ulid::from_parts(3, 3),
        "eu-only".to_string(),
        vec![PlacementSelector {
            node_id: None,
            location: Some("eu-west".to_string()),
            labels: vec![LabelMatch {
                key: "tier".to_string(),
                value: "hot".to_string(),
            }],
            executor_kind: None,
        }],
    )
    .unwrap();
    let policy = VerifiedPolicy::verify(policy).unwrap();
    let secret = iroh::SecretKey::from_bytes(&[2; 32]);
    let publication = PolicyPublicationClaim::new(
        realm(),
        &policy,
        node(),
        UserId::nil(realm()),
        Ulid::from_parts(2, 2),
        1,
        [7; 32],
    )
    .sign(&secret);
    PlacementPolicyDocument::new(realm(), &policy, publication)
}

fn rejection() -> SyncRejection {
    let event = DocumentEvent::Delete {
        event_id: Ulid::from_parts(9, 9),
        target: config_target(),
        change: change(DocumentChangeKind::Delete, PlacementRef::NIL),
    };
    SyncRejection::new(identity(), event, "refused")
}

fn cursor_row() -> Row {
    ("cursors", Key::from(vec![1]), Value::from(vec![2]))
}

fn invalid<T: std::fmt::Debug>(ran: Ran<T>) -> bool {
    matches!(ran.output, Err(ApplyError::Invalid(_)))
}

#[test]
fn graph_needs_delete() {
    let plan = |record| GraphLifecyclePlan {
        record,
        primary_bytes: vec![1],
    };
    assert!(!run(plan(tombstone(5)), &nothing()).output());
    assert!(!run(plan(tombstone(11)), &deleted_document()).output());

    let ran = run(plan(tombstone(5)), &deleted_document());
    assert_eq!(ran.writes.len(), 1);
    assert_eq!(ran.writes[0].2, Value::from(vec![1]));
    assert!(ran.output());
}

#[test]
fn lifecycle_stores_delete() {
    let target = DocumentTarget::MetadataDocumentLifecycle {
        document_id: document_id(),
    };
    let revision = change(DocumentChangeKind::Upsert, placed());
    let plan = DocumentLifecyclePlan {
        record: MetadataLifecycleRecord::Delete {
            event: delete_record(),
        },
        change: revision,
    };
    let ran = run(plan.clone(), &nothing());

    // The shard manifest alone holds the revision; without a shard a sync revision does.
    let held: Vec<_> = (ran.writes.iter())
        .filter(|(space, _, _)| [SHARD_MANIFEST_KEYSPACE, SYNC_REVISION_KEYSPACE].contains(space))
        .cloned()
        .collect();
    let entry = shard_revision_entry(&target, &revision).unwrap();
    assert_eq!(held, std::slice::from_ref(&entry));
    assert!(ran.output());
    assert_eq!(entry.0, SHARD_MANIFEST_KEYSPACE);
    let mut unplaced = plan.clone();
    unplaced.change.placement = PlacementRef::NIL;
    let unplaced_row = shard_revision_entry(&target, &unplaced.change).unwrap();
    assert_eq!(unplaced_row.0, SYNC_REVISION_KEYSPACE);
    for (plan, row) in [(plan, entry), (unplaced, unplaced_row)] {
        let first = run(plan.clone(), &nothing());
        let stored = first.writes.into_iter().fold(nothing(), with_row);
        let ran = run(plan.clone(), &stored);
        assert!(ran.unchanged());
        assert!(!ran.output());
        // A revision without its deletion does not keep the deletion out.
        assert!(run(plan, &with_row(nothing(), row)).output());
    }
}

// A pulled delete stores its follow-up row in its own transaction, so a replay that finds the
// delete applied and skips it leaves the queued graph prune in place.
#[test]
fn delete_queues_followups() {
    let queued = QueuedApply {
        plan: lifecycle_delete(),
        node: followup_node(),
        identity: identity(),
    };
    let ran = run(queued.clone(), &nothing());
    let row = followup_row(&followup_node(), &[identity()], deleted_result()).unwrap();
    assert!(ran.writes.contains(&row));
    let stored: Stored = (ran.writes.iter())
        .map(|(space, key, value)| ((*space, key.clone()), value.clone()))
        .collect();
    let replayed = run(queued, &stored);
    assert!(replayed.unchanged());
    assert_eq!(replayed.output(), ApplyOutcome::Skipped);
}

/// The pulled delete of the document, as its lifecycle record.
fn lifecycle_delete() -> ApplyEventPlan {
    let record = MetadataLifecycleRecord::Delete {
        event: delete_record(),
    };
    ApplyEventPlan {
        topic_id: config_topic(),
        actor_id: actor(),
        realm_id: realm(),
        identity: identity(),
        event: DocumentEvent::Upsert {
            event_id: Ulid::from_parts(8, 8),
            target: lifecycle_target(),
            bytes: postcard::to_allocvec(&record).unwrap(),
            change: change(DocumentChangeKind::Upsert, placed()),
        },
    }
}

fn lifecycle_target() -> DocumentTarget {
    DocumentTarget::MetadataDocumentLifecycle {
        document_id: document_id(),
    }
}

/// What the drain has to do after the delete: clean up its graph.
fn deleted_result() -> DocumentReconcileResult {
    DocumentReconcileResult {
        targets: vec![lifecycle_target()],
        metadata_graph_tombstones: vec![tombstone(10)],
        ..DocumentReconcileResult::default()
    }
}

// An inbound or outbox sync runs the refreshes itself and queues only the metadata follow-up,
// in the apply's own transaction: a graph cleanup refused later, and a refused write after the
// cursor moved, leave the obligation stored with the delete it came with.
#[test]
fn metadata_followup_stored() {
    let node = FollowUpNode {
        from: AppliedStep::Metadata,
        ..followup_node()
    };
    let queued = QueuedApply {
        plan: lifecycle_delete(),
        node,
        identity: identity(),
    };
    let ran = run(queued, &nothing());
    let row = followup_row(&node, &[identity()], deleted_result()).unwrap();
    assert!(ran.writes.contains(&row));
    let stored = AppliedSync::from_bytes(&row.2).unwrap();
    assert_eq!(stored.next, AppliedStep::Metadata);
}

#[test]
fn lifecycle_refuses_mismatch() {
    let mut event = create_event();
    event.event_id = Ulid::from_parts(1, 1);
    let plan = DocumentLifecyclePlan {
        record: MetadataLifecycleRecord::Upsert {
            event: Box::new(event),
        },
        change: change(DocumentChangeKind::Upsert, placed()),
    };
    assert!(invalid(run(plan, &nothing())));
}

#[test]
fn mapping_checks_placement() {
    let plan = |placement| PidMappingPlan {
        realm_id: realm(),
        incoming: pid_mapping(),
        placement,
    };
    assert_eq!(
        run(plan(PlacementRef::NIL), &nothing()).output(),
        PlacementOutcome::Rejected
    );
    assert_eq!(run(plan(placed()), &nothing()).output(), config_missing());
}

#[test]
fn policy_checks_placement() {
    let plan = |placement| PolicyDocumentPlan {
        realm_id: realm(),
        incoming: policy_document(),
        placement,
    };
    assert_eq!(
        run(plan(PlacementRef::NIL), &nothing()).output(),
        PlacementOutcome::Rejected
    );
    assert_eq!(run(plan(placed()), &nothing()).output(), config_missing());
}

#[test]
fn policy_change_waits() {
    let plan = PolicyChangePlan {
        realm_id: realm(),
        document: policy_document(),
        placement: placed(),
    };
    assert_eq!(run(plan, &nothing()).output(), config_missing());
}

#[test]
fn link_checks_target() {
    let change = change(DocumentChangeKind::Upsert, placed());
    let wrong = LinkPlan {
        realm_id: realm(),
        target: config_target(),
        bytes: None,
        change,
    };
    assert_eq!(run(wrong, &nothing()).output(), PlacementOutcome::Rejected);
}

#[test]
fn watch_applies_once() {
    let target = DocumentTarget::WatchSubscription {
        owner: UserId::nil(realm()),
        watch_id: Ulid::from_parts(1, 2),
    };
    let upsert = change(DocumentChangeKind::Upsert, PlacementRef::NIL);
    let plan = WatchChangePlan {
        target: target.clone(),
        bytes: Some(vec![1]),
        change: upsert,
    };
    let ran = run(plan.clone(), &nothing());
    assert_eq!(ran.writes.len(), 3);
    assert!(ran.output());

    let stored = with_row(nothing(), revision_row(&target, &upsert));
    let ran = run(plan, &stored);
    assert!(ran.unchanged());
    assert!(!ran.output());

    let delete = WatchChangePlan {
        target: target.clone(),
        bytes: None,
        change: change(DocumentChangeKind::Delete, PlacementRef::NIL),
    };
    let ran = run(delete, &stored);
    let row = (target.storage_keyspace(), target.storage_key());
    assert_eq!(ran.deletes, vec![row]);
}

// A restored node publishes in a new series, so an event from before its restore may arrive after a
// newer one. An equal number keeps the order of arrival, and a row without a number takes any event.
#[test]
fn delayed_snapshot_skipped() {
    let (realm_id, node_id) = (realm(), node());
    let mask = WatchEventMask::from_kinds([WatchEventKind::MetadataCreated]);
    let digest = |path: &str| {
        let watches = [(path.to_string(), mask)];
        let digest = WatchInterestDigest::from_subscriptions(node_id, watches);
        digest.to_bytes().unwrap()
    };
    let usage = |objects| {
        let snapshot = NodeUsageSnapshot {
            node_id,
            counters: UsageCounters {
                objects,
                ..UsageCounters::default()
            },
            replicas: UsageCounters::default(),
            revisions: BTreeMap::new(),
        };
        snapshot.to_bytes().unwrap()
    };
    let usage_target = DocumentTarget::NodeUsage {
        realm_id,
        node_id,
        group_id: Some(group_id()),
    };
    let interest = DocumentTarget::WatchInterest { realm_id, node_id };
    let digests = ["/today/**", "/new/**", "/old/**"].map(digest);
    let dirty_group = dirty_group_key(group_id());
    let cases = [
        (interest, digests, interest_dirty_key(realm_id)),
        (usage_target, [1, 3, 2].map(usage), dirty_group),
    ];
    for (target, [today, new, old], dirty) in cases {
        let topic_id = target.sync_topic_id(realm_id, &PlacementRef::NIL);
        let peer = irokle::PeerId::from_bytes(*node_id.as_bytes());
        let row = (target.storage_keyspace(), target.storage_key());
        let mut stored = with_row(nothing(), (row.0, row.1.clone(), today.clone().into()));
        for (series, number, bytes, expected) in [
            (7, 20, &new, &new),
            (0, 19, &old, &new),
            (7, 20, &today, &today),
        ] {
            let actor_id = irokle::actor_id_for(topic_id, peer).in_series(series);
            let mut change = change(DocumentChangeKind::Upsert, PlacementRef::NIL);
            change.current.generation = number;
            let plan = ApplyEventPlan {
                topic_id,
                actor_id,
                realm_id,
                identity: SyncQuarantineIdentity {
                    topic: topic_id,
                    actor: actor_id,
                    ..identity()
                },
                event: DocumentEvent::Upsert {
                    event_id: change.current.event_id,
                    target: target.clone(),
                    bytes: bytes.clone(),
                    change,
                },
            };
            if series == 0 {
                // The node itself gets it back with a number above its own. It publishes again unless
                // it holds the same content already, or its own announcement would never settle.
                change.current.generation = number - 1;
                let local = with_row(stored.clone(), revision_row(&target, &change));
                let same = with_row(local.clone(), (row.0, row.1.clone(), old.clone().into()));
                let replay = QueuedApply {
                    node: FollowUpNode {
                        node_id,
                        realm_id,
                        from: AppliedStep::Metadata,
                    },
                    identity: plan.identity,
                    plan: plan.clone(),
                };
                for (local, publishes) in [(local, true), (same, false)] {
                    let returned = run(replay.clone(), &local);
                    let marked = returned.writes.iter().any(|(_, key, _)| **key == *dirty);
                    assert_eq!(marked, publishes, "{target:?}");
                    returned.output.unwrap();
                    if !publishes {
                        continue;
                    }
                    // Built again, but not announced yet: the same event a second time leaves
                    // another marker, as the first one goes with that announcement.
                    let mut rebuilt = returned.writes.into_iter().fold(local, with_row);
                    rebuilt.insert(row.clone(), new.clone().into());
                    let again = run(replay.clone(), &rebuilt);
                    again.output.unwrap();
                    let after = again.writes.into_iter().fold(rebuilt.clone(), with_row);
                    let marker = (row.0, dirty.clone().into());
                    assert_eq!(after[&row].as_ref(), old.as_slice(), "{target:?}");
                    assert_ne!(after[&marker], rebuilt[&marker], "{target:?}");
                }
            }
            let ran = run(plan, &stored);
            stored = ran.writes.into_iter().fold(stored, with_row);
            ran.output.unwrap();
            assert_eq!(
                stored[&row].as_ref(),
                expected.as_slice(),
                "{target:?} {number}"
            );
        }
    }
}

#[test]
fn create_respects_fence() {
    let target = DocumentTarget::MetadataCreateEvent {
        document_id: document_id(),
        event_id: Ulid::from_parts(7, 7),
    };
    let plan = CreateEventPlan {
        event: create_event(),
        target: target.clone(),
        bytes: vec![1],
    };
    let row = create_event_entry(&create_event()).unwrap();
    let written = (row.0, row.1.clone(), Value::from(vec![1]));
    assert_eq!(run(plan.clone(), &nothing()).writes, vec![written]);
    assert!(run(plan.clone(), &deleted_document()).unchanged());
    // The one row of a document's create never changes to another create.
    let mut other = create_event();
    other.event_id = Ulid::from_parts(70, 7);
    let stored = with_row(nothing(), create_event_entry(&other).unwrap());
    assert!(run(plan, &stored).unchanged());
}

#[test]
fn batch_moves_cursors() {
    let empty = CreateBatchPlan::new(Vec::new(), Vec::new(), Vec::new()).unwrap();
    let ran = run(empty, &nothing());
    assert!(ran.unchanged());
    assert_eq!(ran.output(), CreateBatchOutcome::default());

    let cursor = vec![(config_topic(), cursor_row())];
    let plan = CreateBatchPlan::new(Vec::new(), cursor, Vec::new()).unwrap();
    assert!(run(plan, &nothing()).writes.contains(&cursor_row()));
}

/// A create whose structured id rides the seeded metadata binding, and the stored realm config
/// that accepts its placement.
pub(super) fn accepted_create() -> (PendingCreateApply, Stored) {
    let mut config = RealmConfigDocument::default_for_realm(realm(), Vec::new());
    config.seed_default_placement();
    let strategy_id = config.default_strategy_id.expect("seeded default strategy");
    let handle = PlacementHandle::new(METADATA_HANDLE).unwrap();
    let id = MetaResourceId::from_parts(7, handle, BucketId::new(0).unwrap(), 9).unwrap();
    let document_id = id.as_ulid();
    let placement = PlacementRef {
        strategy_id,
        shard: 0,
    };
    let path = "datasets/accepted";
    let mut record = create_event();
    record.record = MetadataRegistryRecord {
        document_id,
        document_path: path.to_string(),
        graph_iri: MetadataRegistryRecord::graph_iri_for(document_id),
        permission_path: MetadataRegistryRecord::permission_path_for(
            &realm(),
            group_id(),
            path,
            document_id,
        ),
        ..registry_record(placement)
    };
    let target = DocumentTarget::MetadataCreateEvent {
        document_id,
        event_id: record.event_id,
    };
    let pending = PendingCreateApply {
        identity: identity(),
        event: DocumentEvent::Upsert {
            event_id: record.event_id,
            target: target.clone(),
            bytes: vec![1],
            change: change(DocumentChangeKind::Upsert, placement),
        },
        target,
        bytes: postcard::to_allocvec(&record).unwrap(),
        record,
        lifecycle_revision: None,
        message: None,
        mapping: None,
    };
    let config_target = DocumentTarget::RealmConfig { realm_id: realm() };
    let row = (
        config_target.storage_keyspace(),
        config_target.storage_key(),
    );
    let stored = Stored::from([(row, Value::from(postcard::to_allocvec(&config).unwrap()))]);
    (pending, stored)
}

pub(super) fn followup_node() -> FollowUpNode {
    FollowUpNode {
        node_id: node(),
        realm_id: realm(),
        from: AppliedStep::Usage,
    }
}

// An accepted create writes its follow-up row, keyed by its sync identity, in the create
// transaction; moving cursors alone queues none.
#[test]
fn batch_queues_accepted() {
    let (pending, stored) = accepted_create();
    let accepted = (pending.target.clone(), pending.record.clone());
    let plan = CreateBatchPlan::new(vec![pending], Vec::new(), Vec::new()).unwrap();
    let ran = run(plan.queuing(Some(followup_node())), &stored);
    let result = DocumentReconcileResult {
        targets: vec![accepted.0.clone()],
        metadata_create_events: vec![accepted.1.clone()],
        ..DocumentReconcileResult::default()
    };
    let row = followup_row(&followup_node(), &[identity()], result).unwrap();
    assert!(ran.writes.contains(&row));
    assert_eq!(ran.output().accepted, vec![accepted]);

    let cursor = vec![(config_topic(), cursor_row())];
    let plan = CreateBatchPlan::new(Vec::new(), cursor, Vec::new()).unwrap();
    let ran = run(plan.queuing(Some(followup_node())), &nothing());
    assert_eq!(ran.writes, vec![cursor_row()]);
}

// The events one create transaction accepts share one follow-up row in acceptance order, so the
// drain never projects the update before its create, even where their own rows sorted reversed.
#[test]
fn batch_keeps_order() {
    let (create, stored) = accepted_create();
    let alone = |identity: SyncQuarantineIdentity| {
        let empty = DocumentReconcileResult::default();
        let row = followup_row(&followup_node(), &[identity], empty).unwrap();
        row.1.to_vec()
    };
    let first = alone(create.identity);
    let sorts_first = |actor_seq| {
        let mut identity = create.identity;
        identity.actor_seq = actor_seq;
        alone(identity) < first
    };
    let actor_seq = (2..64)
        .find(|seq| sorts_first(*seq))
        .expect("an identity whose own row sorts first");
    let update = accepted_update(&create, actor_seq);
    let order = [create.clone(), update.clone()];
    let plan = CreateBatchPlan::new(order.to_vec(), Vec::new(), Vec::new()).unwrap();
    let ran = run(plan.queuing(Some(followup_node())), &stored);
    let result = DocumentReconcileResult {
        targets: vec![create.target.clone(), update.target.clone()],
        metadata_create_events: vec![create.record.clone(), update.record.clone()],
        ..DocumentReconcileResult::default()
    };
    let identities = [create.identity, update.identity];
    let row = followup_row(&followup_node(), &identities, result).unwrap();
    let queued: Vec<_> = (ran.writes.iter())
        .filter(|(space, ..)| *space == APPLIED_SYNC_KEYSPACE)
        .collect();
    assert_eq!(queued, vec![&row]);
}

/// The persistent id of `document_id`, minted by this node `at`.
fn active_mapping(document_id: Ulid, at: u64) -> PersistentIdMapping {
    let owner = UserId::nil(realm());
    let path = "/documents/test".to_string();
    let revision = PersistentIdRevision {
        event_id: Ulid::from_parts(at, 1),
        actor: node(),
        occurred_at_ms: at,
    };
    let mut mapping =
        PersistentIdMapping::requested(document_id, false, owner, None, true, path, revision);
    assert!(mapping.activate(owner, revision));
    mapping
}

/// The event of `mapping`, sent by the node that made its revision.
fn mapping_event(mapping: &PersistentIdMapping, placement: PlacementRef) -> ApplyEventPlan {
    let publisher = irokle::PeerId::from_bytes(*mapping.revision.actor.as_bytes());
    ApplyEventPlan {
        topic_id: config_topic(),
        actor_id: irokle::actor_id_for(config_topic(), publisher),
        realm_id: realm(),
        identity: identity(),
        event: DocumentEvent::Upsert {
            event_id: mapping.revision.event_id,
            target: persistent_id_target(mapping.target),
            bytes: mapping.to_bytes().unwrap(),
            change: persistent_id_change(mapping, placement),
        },
    }
}

// Mapping events of one document see each other inside the commit, so the newest stays.
#[test]
fn mapping_events_join() {
    let (create, stored) = accepted_create();
    let record = &create.record.record;
    let events = [20, 30, 10]
        .map(|at| mapping_event(&active_mapping(record.document_id, at), record.placement));
    let cursor = vec![(config_topic(), cursor_row())];
    let plan = CreateBatchPlan::new(vec![create.clone()], cursor, Vec::new()).unwrap();
    let ran = run(plan.applying(events.to_vec()), &stored);
    let rows: Vec<_> = (ran.writes.iter())
        .filter(|(space, ..)| *space == ID_MAPPING_KEYSPACE)
        .collect();
    let [(_, _, value)] = rows[..] else {
        panic!("one mapping row is written: {rows:?}");
    };
    let written = PersistentIdMapping::from_bytes(value).unwrap();
    assert_eq!(written.revision.occurred_at_ms, 30);
    assert!(ran.writes.contains(&cursor_row()));
    let outcome = ran.output();
    assert_eq!(outcome.applied.len(), 3);
    assert_eq!(outcome.accepted.len(), 1);
    assert_eq!(outcome.failed, None);
}

// A create enters the persistent id it carries, and never over a newer one, whatever comes first.
#[test]
fn create_enters_mapping() {
    let (mut create, stored) = accepted_create();
    let document_id = create.record.record.document_id;
    let placement = create.record.record.placement;
    let active = active_mapping(document_id, 10);
    let mut withdrawn = active.clone();
    let revision = active_mapping(document_id, 20).revision;
    let owner = UserId::nil(realm());
    assert!(withdrawn.admin_withdraw(owner, "retired".to_string(), revision));
    create.mapping = Some(active.clone());

    let batch = || CreateBatchPlan::new(vec![create.clone()], Vec::new(), Vec::new()).unwrap();
    let entered = |ran: Ran<CreateBatchOutcome>| {
        let written: Vec<_> = (ran.writes.iter())
            .filter(|(space, key, _)| {
                *space == ID_MAPPING_KEYSPACE && key.as_ref() == persistent_id_key(document_id)
            })
            .map(|(_, _, value)| PersistentIdMapping::from_bytes(value).unwrap())
            .collect();
        assert_eq!(ran.output().failed, None);
        written
    };
    assert_eq!(
        entered(run(batch(), &stored)),
        std::slice::from_ref(&active)
    );

    let newer = mapping_event(&withdrawn, placement);
    assert_eq!(
        entered(run(batch().applying(vec![newer.clone()]), &stored)),
        [withdrawn.clone()]
    );
    let row = |mapping: &PersistentIdMapping| {
        let key = Key::from(persistent_id_key(document_id));
        let value = Value::from(mapping.to_bytes().unwrap());
        (ID_MAPPING_KEYSPACE, key, value)
    };
    let ran = run(batch(), &with_row(stored.clone(), row(&withdrawn)));
    assert!(entered(ran).is_empty());
    let alone = CreateBatchPlan::new(Vec::new(), Vec::new(), Vec::new()).unwrap();
    let ran = run(alone.applying(vec![newer]), &with_row(stored, row(&active)));
    assert_eq!(entered(ran), [withdrawn]);
}

// A relay brings a create as its author made it, so the active id in it may be the author's. An id
// of a third node and a withdrawal in the author's name stay refused.
#[test]
fn relayed_create_vouches() {
    let (pending, stored) = accepted_create();
    let mut create = pending.record;
    create.node_id = node();
    let (document_id, placement) = (create.record.document_id, create.record.placement);
    let [relay, third] = [8, 9].map(|seed| iroh::SecretKey::from_bytes(&[seed; 32]).public());
    let brought = |mapping: &PersistentIdMapping, publisher: NodeId| {
        let lifecycle = MetadataLifecycleRecord::Create {
            event: Box::new(create.clone()),
            message: None,
            mapping: Box::new(mapping.clone()),
        };
        let publisher = irokle::PeerId::from_bytes(*publisher.as_bytes());
        let plan = ApplyEventPlan {
            topic_id: config_topic(),
            actor_id: irokle::actor_id_for(config_topic(), publisher),
            realm_id: realm(),
            identity: identity(),
            event: DocumentEvent::Upsert {
                event_id: create.event_id,
                target: DocumentTarget::MetadataDocumentLifecycle { document_id },
                bytes: postcard::to_allocvec(&lifecycle).unwrap(),
                change: lifecycle_revision_change(&lifecycle, create.node_id, placement),
            },
        };
        match run(plan, &stored).output() {
            ApplyOutcome::Pending(pending) => pending.mapping,
            ApplyOutcome::Rejected(_) => None,
            other => panic!("a create waits for its batch or is refused: {other:?}"),
        }
    };
    let active = active_mapping(document_id, 10);
    let mut foreign = active.clone();
    foreign.revision.actor = third;
    let mut withdrawn = active.clone();
    let revision = active_mapping(document_id, 20).revision;
    assert!(withdrawn.admin_withdraw(UserId::nil(realm()), "retired".to_string(), revision));

    assert_eq!(brought(&active, node()), Some(active.clone()));
    assert_eq!(brought(&active, relay), Some(active));
    assert_eq!(brought(&foreign, relay), None);
    assert_eq!(brought(&withdrawn, relay), None);
}

// All rows that decide on a new document are read at once, so a pass over many documents replays
// them once and not again for each kind of row.
#[test]
fn new_document_reads() {
    let (mut create, stored) = accepted_create();
    let placement = create.record.record.placement;
    create.lifecycle_revision = Some(change(DocumentChangeKind::Upsert, placement));
    let document_id = create.record.record.document_id;
    create.mapping = Some(active_mapping(document_id, 20));
    let cursor = vec![(config_topic(), cursor_row())];
    let plan = CreateBatchPlan::new(vec![create], cursor, Vec::new()).unwrap();
    let plan = plan.queuing(Some(followup_node()));
    let mut operation = PlanOperation::new(plan);
    let Ok(Next::Call(IoCall::Read(keys))) = operation.first() else {
        panic!("a plan reads its rows first");
    };
    let values = keys.iter().map(|key| stored.get(key).cloned()).collect();
    let writes = match operation.next(IoResult::Values(values)) {
        Ok(Next::Call(IoCall::Write(writes))) => writes,
        other => panic!("the plan asked again: {other:?}"),
    };
    let spaces: BTreeSet<_> = writes.iter().map(|(space, ..)| *space).collect();
    assert!(spaces.contains(ID_MAPPING_KEYSPACE) && spaces.contains(EVENT_LOG_KEYSPACE));
}

// A failing event keeps only the cursor of its own topic back.
#[test]
fn failure_holds_topic() {
    let (create, mut stored) = accepted_create();
    let record = &create.record.record;
    let mapping = active_mapping(record.document_id, 20);
    let broken = (
        ID_MAPPING_KEYSPACE,
        Key::from(persistent_id_key(record.document_id)),
    );
    stored.insert(broken, Value::from(vec![0xff; 3]));
    let other = irokle::TopicId::from_bytes([8; 32]);
    let row = (
        APPLIED_OPS_KEYSPACE,
        Key::from(vec![8]),
        Value::from(vec![9]),
    );
    let cursors = vec![(config_topic(), cursor_row()), (other, row.clone())];
    let plan = CreateBatchPlan::new(Vec::new(), cursors, Vec::new()).unwrap();
    let events = vec![mapping_event(&mapping, record.placement)];
    let ran = run(plan.applying(events), &stored);
    assert_eq!(ran.writes, vec![row]);
    assert!(ran.output().failed.is_some());
}

// Old events of a group that is deleted for good are fenced out, so their topic moves on; those
// of a group whose deletion is pending wait.
#[test]
fn deleted_group_passes() {
    let (create, stored) = accepted_create();
    let written = |phase| {
        let owner = UserId::nil(realm());
        let plan = GroupDeletePlan {
            request_id: Ulid::from_parts(2, 2),
            group_id: group_id(),
            realm_id: realm(),
            owner,
            requested_by: owner,
            coordinator: node(),
            nodes: [node()].into(),
        };
        let record = GroupDeleteRecord {
            plan,
            phase,
            deleted_by: None,
            event: None,
        };
        let key = Key::from(group_id().to_bytes().to_vec());
        let value = Value::from(record.to_bytes().unwrap());
        let stored = with_row(stored.clone(), (GROUP_DELETE_KEYSPACE, key, value));
        let cursor = vec![(config_topic(), cursor_row())];
        let batch = CreateBatchPlan::new(vec![create.clone()], cursor, Vec::new()).unwrap();
        run(batch, &stored).writes
    };
    assert_eq!(written(GroupDeletePhase::Deleted), vec![cursor_row()]);
    assert!(written(GroupDeletePhase::Preparing).is_empty());
}

// A replicated create waits for the end of the pass without a storage call.
#[test]
fn create_takes_none() {
    let (create, _) = accepted_create();
    let mut event = create.event.clone();
    if let DocumentEvent::Upsert { bytes, .. } = &mut event {
        *bytes = postcard::to_allocvec(&create.record).unwrap();
    }
    let topic = event.target().sync_topic_id(realm(), &event.placement());
    let events = vec![batch_event(event)];
    let mut batch = ApplyBatchOperation::new(topic, realm(), events, Vec::new());
    let Ok(Next::Done(outcome)) = batch.first() else {
        panic!("a create asks for no storage call");
    };
    assert_eq!(outcome.pending_creates.len(), 1);
    assert!(outcome.deferred_creates);
}

fn accepted_update(create: &PendingCreateApply, actor_seq: u64) -> PendingCreateApply {
    let mut update = create.clone();
    update.identity.actor_seq = actor_seq;
    update.record.event_id = Ulid::from_parts(8, 8);
    update.record.record.last_event_id = update.record.event_id;
    update.record.payload = batch_payload(MetadataBatchSource::UpsertContextualEntity {
        jsonld: r##"{"@id":"#person","@type":"Person"}"##.to_string(),
    });
    update.target = DocumentTarget::MetadataCreateEvent {
        document_id: update.record.record.document_id,
        event_id: update.record.event_id,
    };
    update
}

// Two concurrent changes of a document in one pass leave the newer revision, in either order, as
// two passes do.
#[test]
fn newer_revision_stays() {
    let (create, stored) = accepted_create();
    let document_id = create.record.record.document_id;
    let placement = create.record.record.placement;
    let update = |actor_seq: u64, generation: u64| {
        let mut update = accepted_update(&create, actor_seq);
        let mut revision = change(DocumentChangeKind::Upsert, placement);
        revision.current.generation = generation;
        update.record.event_id = Ulid::from_parts(8, u128::from(actor_seq));
        update.record.record.last_event_id = update.record.event_id;
        update.target = DocumentTarget::MetadataDocumentLifecycle { document_id };
        update.lifecycle_revision = Some(revision);
        update
    };
    let (older, newer) = (update(2, 5), update(3, 6));
    for order in [[&older, &newer], [&newer, &older]] {
        let pending = [&create].into_iter().chain(order).cloned().collect();
        let plan = CreateBatchPlan::new(pending, Vec::new(), Vec::new()).unwrap();
        let ran = run(plan, &stored);
        let revision = newer.lifecycle_revision.unwrap();
        let entry = shard_revision_entry(&newer.target, &revision).unwrap();
        let mut rows = ran.writes.iter();
        let row = rows.rfind(|(space, key, _)| (*space, key) == (entry.0, &entry.1));
        assert_eq!(row, Some(&entry));
    }
}

// Batches of one document that separate transactions accept are queued in that order under
// their own ids, so the drain projects the update after its create whatever the ids sort as.
#[test]
fn transactions_keep_order() {
    let (create, mut stored) = accepted_create();
    let document_id = create.record.record.document_id;
    let first = CreateBatchPlan::new(vec![create.clone()], Vec::new(), Vec::new()).unwrap();
    let ran = run(first.queuing(Some(followup_node())), &stored);
    let entry = |sequence: u64, identity: SyncQuarantineIdentity| {
        let id = Value::from(followup_id(&[identity]).to_bytes().to_vec());
        let key = order_entry_key(document_id, sequence);
        (APPLIED_ORDER_KEYSPACE, key, id)
    };
    let counter = |next: u64| {
        let key = order_counter_key(document_id);
        let next = Value::from(next.to_be_bytes().to_vec());
        (APPLIED_ORDER_KEYSPACE, key, next)
    };
    assert!(ran.writes.contains(&entry(0, create.identity)));
    assert!(ran.writes.contains(&counter(1)));
    let written: Stored = (ran.writes.into_iter())
        .map(|(space, key, value)| ((space, key), value))
        .collect();
    stored.extend(written);

    let update = accepted_update(&create, 2);
    let second = CreateBatchPlan::new(vec![update.clone()], Vec::new(), Vec::new()).unwrap();
    let ran = run(second.queuing(Some(followup_node())), &stored);
    assert!(ran.writes.contains(&entry(1, update.identity)));
    assert!(ran.writes.contains(&counter(2)));
}

#[test]
fn batch_rejects_invalid() {
    let mut record = create_event();
    record.event_id = Ulid::from_parts(1, 1);
    let target = DocumentTarget::MetadataCreateEvent {
        document_id: document_id(),
        event_id: record.event_id,
    };
    let pending = PendingCreateApply {
        identity: identity(),
        event: DocumentEvent::Upsert {
            event_id: record.event_id,
            target: target.clone(),
            bytes: vec![1],
            change: change(DocumentChangeKind::Upsert, placed()),
        },
        target,
        record,
        bytes: vec![1],
        lifecycle_revision: None,
        message: None,
        mapping: None,
    };
    let plan = CreateBatchPlan::new(vec![pending], Vec::new(), Vec::new()).unwrap();
    let ran = run(plan, &nothing());
    assert!(!ran.writes.is_empty());
    let outcome = ran.output();
    assert_eq!(outcome.notes.len(), 1);
    assert!(outcome.accepted.is_empty());
}

#[test]
fn evidence_moves_cursor() {
    let plan = CursorEvidencePlan {
        rejections: vec![rejection()],
        cursor: cursor_row(),
    };
    let ran = run(plan, &nothing());
    assert_eq!(ran.writes.len(), 3);
    assert_eq!(ran.writes.last(), Some(&cursor_row()));
    assert!(ran.output());
}

#[test]
fn full_holds_cursor() {
    let usage = SyncQuarantineUsage {
        records: QUARANTINE_MAX_RECORDS,
        bytes: 0,
    };
    let stored = with_row(nothing(), quarantine_usage_entry(usage).unwrap());
    let plan = CursorEvidencePlan {
        rejections: vec![rejection()],
        cursor: cursor_row(),
    };
    let ran = run(plan, &stored);
    assert!(ran.unchanged());
    assert!(!ran.output());
}

#[test]
fn superseded_info_cleared() {
    // An applied node info upsert drops the earlier advertisements of its publisher for that node
    // that were rejected only for their payload, and releases their usage. A later one, a policy
    // refusal, a rejected delete and another node's row stay.
    let decode = "invalid node info document: Found a bool that wasn't 0 or 1";
    let row = |seq: u64, node_id, reason: &str| {
        let (identity, event) = info_upsert(seq, node_id);
        let rejection = SyncRejection::new(identity, event, reason);
        let record = SyncQuarantineRecord::new(identity, rejection.evidence, reason, 1);
        quarantine_row_entry(&record).unwrap()
    };
    let deleted = {
        let (identity, _) = info_upsert(2, node());
        let event = DocumentEvent::Delete {
            event_id: Ulid::from_parts(2, 1),
            target: info_target(node()),
            change: change(DocumentChangeKind::Delete, PlacementRef::NIL),
        };
        let record = SyncQuarantineRecord::new(
            identity,
            SyncRejection::new(identity, event, decode).evidence,
            decode,
            1,
        );
        quarantine_row_entry(&record).unwrap()
    };
    let other = iroh::SecretKey::from_bytes(&[8; 32]).public();
    let rows = [
        row(3, node(), decode),
        row(9, node(), decode),
        row(
            4,
            node(),
            "shard publisher is outside the current holder set",
        ),
        row(1, other, decode),
        deleted,
    ];
    let total: u64 = rows.iter().map(|(_, _, value)| value.len() as u64).sum();
    let usage = SyncQuarantineUsage {
        records: rows.len() as u64,
        bytes: total,
    };
    let mut stored = with_row(nothing(), quarantine_usage_entry(usage).unwrap());
    for row in rows.clone() {
        stored = with_row(stored, row);
    }
    let (applied, event) = info_upsert(5, node());
    let DocumentEvent::Upsert { target, bytes, .. } = event else {
        panic!("an upsert");
    };
    let plan = SupersededInfoPlan {
        identity: applied,
        target: target.clone(),
        realm_id: realm(),
        bytes: bytes.clone(),
    };
    assert_eq!(plan.transaction(), TransactionMode::Write);
    // An equal or older advertisement left another document stored and clears nothing.
    let (_, newer) = info_upsert(6, node());
    let DocumentEvent::Upsert { bytes: newer, .. } = newer else {
        panic!("an upsert");
    };
    let info = |bytes: Vec<u8>| {
        (
            target.storage_keyspace(),
            target.storage_key(),
            Value::from(bytes),
        )
    };
    let stale = run(plan.clone(), &with_row(stored.clone(), info(newer)));
    assert!(stale.unchanged());
    assert!(!stale.output());

    let ran = run(plan.clone(), &with_row(stored, info(bytes.clone())));
    let (space, key, value) = &rows[0];
    assert_eq!(ran.deletes, vec![(*space, key.clone())]);
    let released = SyncQuarantineUsage {
        records: rows.len() as u64 - 1,
        bytes: total - value.len() as u64,
    };
    assert_eq!(ran.writes, vec![quarantine_usage_entry(released).unwrap()]);
    assert!(ran.output());
    let alone = with_row(nothing(), info(bytes));
    assert!(
        run(plan, &alone).unchanged(),
        "nothing quarantined changes nothing"
    );
}

#[test]
fn replay_keeps_newer() {
    // A byte-identical replay at a higher sequence must keep a lower-sequence rejection whose
    // epoch supersedes the stored document, and a shard target with nil placement never panics.
    use crate::structs::storage::node_info::AdvertisementEpoch;
    use crate::sync_checks::quarantined_node_info;
    let decode = "invalid node info document: Found a bool that wasn't 0 or 1";
    let epoch = |step| AdvertisementEpoch {
        membership_generation: 1,
        publisher_generation: step,
        observed_at_ms: step,
    };
    let make = |seq: u64, step: u64| {
        let (identity, event) = info_upsert_epoch(seq, node(), epoch(step));
        let rejection = SyncRejection::new(identity, event, decode);
        let record = SyncQuarantineRecord::new(identity, rejection.evidence, decode, 1);
        quarantine_row_entry(&record).unwrap()
    };
    let older = make(2, 4);
    let newer = make(3, 10);
    let total = (older.2.len() + newer.2.len()) as u64;
    let usage = SyncQuarantineUsage {
        records: 2,
        bytes: total,
    };
    let (mut replay_id, replay_event) = info_upsert_epoch(1, node(), epoch(5));
    replay_id.actor_seq = 5;
    let DocumentEvent::Upsert { target, bytes, .. } = replay_event else {
        panic!("an upsert");
    };
    let info = (
        target.storage_keyspace(),
        target.storage_key(),
        Value::from(bytes.clone()),
    );
    let stored = with_row(
        with_row(
            with_row(
                with_row(nothing(), info),
                quarantine_usage_entry(usage).unwrap(),
            ),
            older.clone(),
        ),
        newer,
    );
    let plan = SupersededInfoPlan {
        identity: replay_id,
        target,
        realm_id: realm(),
        bytes,
    };
    let ran = run(plan, &stored);
    assert_eq!(ran.deletes, vec![(older.0, older.1)]);
    assert!(ran.output());

    let shard = DocumentEvent::Upsert {
        event_id: Ulid::from_parts(7, 1),
        target: DocumentTarget::Group {
            group_id: Ulid::from_bytes([7; 16]),
        },
        bytes: Vec::new(),
        change: change(DocumentChangeKind::Upsert, PlacementRef::NIL),
    };
    let record = SyncQuarantineRecord::new(
        replay_id,
        SyncRejection::new(replay_id, shard, decode).evidence,
        decode,
        1,
    );
    assert!(quarantined_node_info(&record, realm()).is_none());
}

#[test]
fn admin_checks_target() {
    let plan = AdminOperationPlan {
        target: DocumentTarget::RealmAuthorization { realm_id: realm() },
        event: single_event(1),
    };
    assert_eq!(AdminOperationPlan::conflict_retries(), 63);
    assert!(invalid(run(plan, &nothing())));
}

#[test]
fn run_checks_target() {
    let wrong = ConfigRunPlan {
        target: DocumentTarget::RealmAuthorization { realm_id: realm() },
        events: vec![single_event(1)],
    };
    assert!(invalid(run(wrong, &nothing())));
    let empty = ConfigRunPlan {
        target: config_target(),
        events: Vec::new(),
    };
    assert!(run(empty, &nothing()).unchanged());
}

#[test]
fn distribution_checks_event() {
    let plan = |target, event| DistributionPlan { target, event };
    let wrong_target = DocumentTarget::RealmAuthorization { realm_id: realm() };
    assert!(invalid(run(
        plan(wrong_target, snapshot_event(1, 1)),
        &nothing()
    )));
    assert!(invalid(run(
        plan(config_target(), single_event(1)),
        &nothing()
    )));
    assert!(invalid(run(
        plan(config_target(), snapshot_event(1, 1)),
        &nothing()
    )));
}

#[test]
fn parked_retry_empty() {
    let plan = RetryParkedPlan { realm_id: realm() };
    assert!(run(plan, &nothing()).unchanged());
}

#[test]
fn fork_needs_snapshots() {
    let plan = ReplayForkPlan {
        earlier: snapshot_event(1, 1),
        event: snapshot_event(2, 1),
    };
    let ran = run(plan, &nothing());
    assert!(ran.unchanged());
    assert!(!ran.output());
}

#[test]
fn check_refuses_topic() {
    let mut plan = check_plan(single_event(1));
    plan.topic_id = irokle::TopicId::from_bytes([9; 32]);
    let (validation, _) = run(plan, &nothing()).output();
    assert!(matches!(validation, AdminEventValidation::Invalid(_)));
}

#[test]
fn check_refuses_signature() {
    let mut plan = check_plan(single_event(1));
    plan.signature = signature();
    let (validation, _) = run(plan, &nothing()).output();
    assert_eq!(
        validation,
        AdminEventValidation::Invalid("admin event is not signed by its origin node".to_string())
    );
}

// A change of a group names its realm and what it is judged by, or it counts nowhere.
#[test]
fn check_needs_clocks() {
    let group_id = Ulid::from_parts(5, 5);
    let target = DocumentTarget::GroupAuthorization { group_id };
    let verdict = |known_clocks: Option<KnownClocks>, realm_id: RealmId| {
        let mut event = single_event(1);
        event.target = AdminDocumentTarget::Group { group_id };
        event.op = AdminDocumentOperation::DisplayNameSet {
            display_name: "group".to_string(),
        };
        event.known_clocks = known_clocks;
        (event.actor.realm_id, event.actor.user_id) = (realm_id, UserId::nil(realm_id));
        let mut plan = check_plan(event);
        plan.target = target.clone();
        plan.placement.shard = 1;
        plan.placement.strategy_id = Ulid::from_parts(4, 4);
        plan.topic_id = target.sync_topic_id(realm(), &plan.placement);
        let bytes = plan.event.signing_bytes(&plan.placement).unwrap();
        plan.signature = iroh::SecretKey::from_bytes(&[2; 32]).sign(&bytes);
        run(plan, &nothing()).output().0
    };
    let named = Some(KnownClocks::default());
    let unnamed = "admin event does not name what its target is judged by".to_string();
    let unnamed = AdminEventValidation::Rejected(unnamed);
    assert_eq!(verdict(None, realm()), unnamed);
    assert_ne!(verdict(named.clone(), realm()), unnamed);
    let elsewhere = "admin event belongs to another realm".to_string();
    assert_eq!(
        verdict(named, RealmId::from_bytes([9; 32])),
        AdminEventValidation::Invalid(elsewhere)
    );
}

#[test]
fn event_rejects_document() {
    let target = DocumentTarget::NodeInfo {
        realm_id: realm(),
        node_id: node(),
    };
    let plan = ApplyEventPlan {
        topic_id: config_topic(),
        actor_id: actor(),
        realm_id: realm(),
        identity: identity(),
        event: DocumentEvent::Upsert {
            event_id: Ulid::from_parts(9, 9),
            target,
            bytes: vec![0xff],
            change: change(DocumentChangeKind::Upsert, PlacementRef::NIL),
        },
    };
    // This node may store a newer info of its own between the read and the write.
    assert_eq!(plan.transaction(), TransactionMode::Write);
    let ran = run(plan, &nothing());
    assert!(ran.unchanged());
    assert!(matches!(ran.output(), ApplyOutcome::Rejected(_)));
}

#[test]
fn reads_missing_documents() {
    let target = config_target();
    let row = (target.storage_keyspace(), target.storage_key());
    let mut rows = PlanRows::with_rows([(row, None)], NOW_MS);
    let dependency = DocumentSyncDependency::RealmConfig(realm());
    assert_eq!(dependency_available(&mut rows, dependency), Ok(false));
    assert_eq!(
        relay_allowed(&mut rows, config_topic(), actor(), realm()),
        Ok(false)
    );
}

// A restart after a grant and its cursor must still refresh the holder's watch digest.
#[test]
fn grant_keeps_refresh() {
    use crate::admin_documents::{
        AdminDocumentOperation, AdminDocumentTarget, AdminRoleDefinition,
    };
    use crate::keyspaces::WATCH_INTEREST_KEYSPACE;
    use crate::structs::execution::notification_watch::interest_dirty_key;
    use crate::structs::identity::auth::Permission;
    use crate::structs::identity::group::GroupAuthorizationDocument;

    let group_id = group_id();
    let owner = UserId::local(Ulid::from_parts(6, 1), realm());
    let user_id = UserId::local(Ulid::from_parts(6, 2), realm());
    let target = DocumentTarget::GroupAuthorization { group_id };
    let role_id = Ulid::from_parts(7, 7);
    let role = AdminRoleDefinition {
        role_id,
        name: "reader".to_string(),
        permissions: BTreeMap::from([(format!("/{}/g/{group_id}/**", realm()), Permission::READ)]),
    };
    let changes = [
        AdminDocumentOperation::GroupCreated {
            realm_id: realm(),
            display_name: "group".to_string(),
            owner,
        },
        AdminDocumentOperation::GroupRoleCreated { role },
        AdminDocumentOperation::GroupAssignmentAdded { role_id, user_id },
    ];
    let mut stored = nothing();
    for (seq, op) in (1..).zip(changes) {
        let mut event = single_event(seq);
        event.target = AdminDocumentTarget::Group { group_id };
        event.actor.user_id = owner;
        event.observed.advance(event.origin_node_id, seq - 1);
        event.op = op;
        let plan = AdminOperationPlan {
            target: target.clone(),
            event,
        };
        let node = FollowUpNode {
            from: AppliedStep::Metadata,
            ..followup_node()
        };
        let identity = SyncQuarantineIdentity {
            actor_seq: seq,
            ..identity()
        };
        let grant = run(
            QueuedApply {
                plan,
                node,
                identity,
            },
            &stored,
        );
        grant.output.unwrap();
        for row in grant.deletes {
            stored.remove(&row);
        }
        for (space, key, value) in grant.writes {
            stored.insert((space, key), value);
        }
        if seq < 3 {
            stored.retain(|(space, _), _| {
                ![APPLIED_SYNC_KEYSPACE, WATCH_INTEREST_KEYSPACE].contains(space)
            });
        }
    }
    let bytes = &stored[&(target.storage_keyspace(), target.storage_key())];
    let group = GroupAuthorizationDocument::from_bytes(bytes).unwrap();
    assert!(group.roles[&role_id].assigned_users.contains(&user_id));
    let marker = (
        WATCH_INTEREST_KEYSPACE,
        Key::from(interest_dirty_key(realm())),
    );
    let queued = stored
        .keys()
        .any(|(space, _)| *space == APPLIED_SYNC_KEYSPACE);
    assert!(stored.contains_key(&marker) || queued);
}
