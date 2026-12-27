//! Stores the follow-ups of each replicated apply in the transaction that applies it, so a
//! replay that skips an applied event still finds them queued for the node drain.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::BTreeMap;

use byteview::ByteView;
use ulid::Ulid;

use super::admin::{AdminFollowUp, AdminOperationPlan, ConfigRunPlan};
use super::distribution::{DistributionPlan, Handled};
use super::events::{ApplyEventPlan, ApplyOutcome};
use super::registry::{Row, accepted_events};
use super::stated::StatePlan;
use super::{ApplyError, Step, invalid};
use crate::document::{
    AppliedStep, AppliedSync, DocumentReconcileResult, DocumentTarget, applied_sync_entry,
    order_counter_key, order_entry_key,
};
use crate::id::NodeId;
use crate::keyspaces::{
    APPLIED_ORDER_KEYSPACE, DOCUMENT_LIFECYCLE_KEYSPACE, GRAPH_LIFECYCLE_KEYSPACE,
    NODE_STATS_KEYSPACE,
};
use crate::metadata::{MetadataEventRecord, MetadataLifecycleRecord};
use crate::operation::TransactionMode;
use crate::row_plan::{PlanRows, Planned, RowPlan};
use crate::storage_entries::outbox_write_entry;
use crate::structs::execution::notification::{
    NotificationClass, NotificationKind, NotificationRecord, new_outbox_record,
};
use crate::structs::execution::notification_watch::{dirty_marker_write, watch_notification_id};
use crate::structs::identity::realm::RealmId;
use crate::structs::storage::usage::{DIRTY_GLOBAL_KEY, dirty_group_key};
use crate::structs::sync_quarantine::SyncQuarantineIdentity;

/// An apply plan that also writes its follow-up row for `node` when it changed rows, keyed by
/// `identity`, the event that applied (the last one of a config run).
#[derive(Clone, Debug, PartialEq)]
pub struct QueuedApply<P> {
    pub plan: P,
    pub node: FollowUpNode,
    pub identity: SyncQuarantineIdentity,
}

impl<P> QueuedApply<P> {
    fn queue<T>(
        &self,
        mut planned: Planned<T>,
        result: DocumentReconcileResult,
    ) -> Step<Planned<T>> {
        if !self.node.wants(&result) {
            return Ok(planned);
        }
        planned
            .writes
            .push(followup_row(&self.node, &[self.identity], result)?);
        Ok(planned)
    }

    /// The marker that makes this node build and announce `target` again, if it is its own.
    fn dirty_marker(&self, target: &DocumentTarget) -> Option<Row> {
        let own = |node_id: &NodeId| *node_id == self.node.node_id;
        let generation = || followup_id(&[self.identity]);
        match target {
            DocumentTarget::WatchInterest { realm_id, node_id } if own(node_id) => {
                Some(dirty_marker_write(*realm_id, generation()))
            }
            DocumentTarget::NodeUsage {
                node_id, group_id, ..
            } if own(node_id) => {
                let key = group_id.map_or(DIRTY_GLOBAL_KEY.to_vec(), dirty_group_key);
                let generation = generation().to_bytes().to_vec();
                Some((NODE_STATS_KEYSPACE, key.into(), generation.into()))
            }
            _ => None,
        }
    }

    /// An admin change counts as applied once it changed rows; a duplicate changes none.
    fn queue_target<T>(
        &self,
        mut planned: Planned<T>,
        target: &DocumentTarget,
    ) -> Step<Planned<T>> {
        if planned.writes.is_empty() && planned.deletes.is_empty() {
            return Ok(planned);
        }
        // Rights decide which watches count here. The marker of this commit outlasts a stop
        // before the pass asks for the new digest.
        if let DocumentTarget::GroupAuthorization { .. }
        | DocumentTarget::RealmAuthorization { .. }
        | DocumentTarget::RealmConfig { .. } = target
        {
            let generation = followup_id(&[self.identity]);
            let marker = dirty_marker_write(self.node.realm_id, generation);
            planned.writes.push(marker);
        }
        let result = DocumentReconcileResult {
            targets: vec![target.clone()],
            ..DocumentReconcileResult::default()
        };
        self.queue(planned, result)
    }
}

impl QueuedApply<ApplyEventPlan> {
    /// Tells each user whose change this node accepted that the deletion which hides the document in
    /// `writes` drops it. A change that some deletion had seen was meant to go.
    fn dropped_notices(&self, rows: &mut PlanRows, writes: &[Row]) -> Step<Vec<Row>> {
        let written = |wanted| writes.iter().find(|(space, ..)| *space == wanted);
        let (Some((space, mark, _)), Some((.., deletion))) = (
            written(GRAPH_LIFECYCLE_KEYSPACE),
            written(DOCUMENT_LIFECYCLE_KEYSPACE),
        ) else {
            return Ok(Vec::new());
        };
        let MetadataLifecycleRecord::DeleteSeen { delete } =
            postcard::from_bytes(deletion).map_err(invalid)?
        else {
            return Ok(Vec::new());
        };
        // The authors learned it from the deletion that hid the document first.
        if rows.read(space, mark.clone())?.is_some() {
            return Ok(Vec::new());
        }
        let log = accepted_events(rows, delete.newest.tombstone.document_id)?;
        let own = |event: &&MetadataEventRecord| event.node_id == self.node.node_id;
        let dropped = log.iter().filter(own).filter(|event| delete.misses(event));
        let authors: BTreeMap<_, _> = dropped.map(|event| (event.user_id, event)).collect();
        let now_ms = rows.now_ms();
        let notices = authors.into_iter().map(|(recipient, event)| {
            let kind = NotificationKind::ChangeDropped {
                path: event.record.document_path.clone(),
                group_id: event.record.group_id,
                document_id: event.record.document_id,
            };
            let id = watch_notification_id(self.plan.event.event_id(), recipient.user_ulid);
            let class = NotificationClass::Direct;
            let notice = NotificationRecord::new(id, recipient, class, kind, now_ms);
            outbox_write_entry(&new_outbox_record(id, notice))
                .map_err(|error| invalid(error).into())
        });
        notices.collect()
    }
}

impl RowPlan for QueuedApply<ApplyEventPlan> {
    type Output = ApplyOutcome;
    type Error = ApplyError;

    fn plan(&self, rows: &mut PlanRows) -> Step<Planned<ApplyOutcome>> {
        let mut planned = self.plan.plan(rows)?;
        let ApplyOutcome::Applied {
            target, tombstone, ..
        } = &planned.output
        else {
            return Ok(planned);
        };
        let result = DocumentReconcileResult {
            targets: vec![target.clone()],
            metadata_graph_tombstones: tombstone.iter().map(|record| (**record).clone()).collect(),
            ..DocumentReconcileResult::default()
        };
        planned
            .writes
            .extend(self.dropped_notices(rows, &planned.writes)?);
        // An own event from before a restore may replace newer content, which the marker brings back.
        if let Some((space, key, mut value)) = self.dirty_marker(target) {
            let stored = rows.read(target.storage_keyspace(), target.storage_key())?;
            if (planned.writes.iter()).all(|(.., value)| Some(value) != stored.as_ref()) {
                // An event may apply twice. A publish that saw the first marker clears only that one.
                if let Some(waiting) = rows.read(space, key.clone())? {
                    let hash = blake3::hash(&[waiting.as_ref(), value.as_ref()].concat());
                    value = hash.as_bytes()[..16].to_vec().into();
                }
                planned.writes.push((space, key, value));
            }
        }
        self.queue(planned, result)
    }

    fn transaction(&self) -> TransactionMode {
        self.plan.transaction()
    }
}

impl RowPlan for QueuedApply<AdminOperationPlan> {
    type Output = AdminFollowUp;
    type Error = ApplyError;

    fn plan(&self, rows: &mut PlanRows) -> Step<Planned<AdminFollowUp>> {
        let planned = self.plan.plan(rows)?;
        self.queue_target(planned, &self.plan.target)
    }

    fn conflict_retries() -> u32 {
        AdminOperationPlan::conflict_retries()
    }
}

impl RowPlan for QueuedApply<ConfigRunPlan> {
    type Output = ();
    type Error = ApplyError;

    fn plan(&self, rows: &mut PlanRows) -> Step<Planned<()>> {
        let planned = self.plan.plan(rows)?;
        self.queue_target(planned, &self.plan.target)
    }

    fn conflict_retries() -> u32 {
        ConfigRunPlan::conflict_retries()
    }
}

impl RowPlan for QueuedApply<DistributionPlan> {
    type Output = Handled;
    type Error = ApplyError;

    fn plan(&self, rows: &mut PlanRows) -> Step<Planned<Handled>> {
        let planned = self.plan.plan(rows)?;
        self.queue_target(planned, &self.plan.target)
    }

    fn conflict_retries() -> u32 {
        DistributionPlan::conflict_retries()
    }
}

impl RowPlan for QueuedApply<StatePlan> {
    type Output = Result<bool, String>;
    type Error = ApplyError;

    fn plan(&self, rows: &mut PlanRows) -> Step<Planned<Self::Output>> {
        let planned = self.plan.plan(rows)?;
        self.queue_target(planned, &self.plan.target)
    }

    fn conflict_retries() -> u32 {
        StatePlan::conflict_retries()
    }
}

/// The node whose drain runs the follow-ups a reconcile queues, the realm it serves, and the
/// follow-up the drain starts at: a caller that runs the earlier ones itself queues from later.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct FollowUpNode {
    pub node_id: NodeId,
    pub realm_id: RealmId,
    pub from: AppliedStep,
}

impl FollowUpNode {
    /// Whether `result` leaves the drain work from this node's first follow-up on.
    fn wants(&self, result: &DocumentReconcileResult) -> bool {
        let metadata = !result.metadata_create_events.is_empty()
            || !result.metadata_graph_tombstones.is_empty()
            || (result.targets.iter())
                .any(|target| matches!(target, DocumentTarget::MetadataCreateEvent { .. }));
        self.from != AppliedStep::Metadata || metadata
    }
}

/// The id of the applied sync row of the events one transaction applied: a hash of their sync
/// identities in apply order, so a replay that applies them again writes the same row.
pub fn followup_id(identities: &[SyncQuarantineIdentity]) -> Ulid {
    let mut hasher = blake3::Hasher::new();
    hasher.update(b"aruna-applied-sync-v1\0");
    for identity in identities {
        hasher.update(&identity.storage_key());
    }
    let mut id = [0u8; 16];
    id.copy_from_slice(&hasher.finalize().as_bytes()[..16]);
    Ulid::from_bytes(id)
}

/// The applied sync row of the events one transaction applied, under [`followup_id`].
pub fn followup_row(
    node: &FollowUpNode,
    identities: &[SyncQuarantineIdentity],
    result: DocumentReconcileResult,
) -> Result<Row, ApplyError> {
    let applied = AppliedSync {
        id: followup_id(identities),
        node_id: node.node_id,
        realm_id: Some(node.realm_id),
        result,
        next: node.from,
    };
    applied_sync_entry(&applied).map_err(invalid)
}

/// The rows that queue batch `id` after every earlier queued batch of each of `documents`, in
/// the transaction that accepts them: its entry under the document's next sequence, and the
/// advanced counter. The drain projects a document's batches in this order.
pub(super) fn order_rows(rows: &mut PlanRows, documents: &[Ulid], id: Ulid) -> Step<Vec<Row>> {
    for document_id in documents {
        rows.want(APPLIED_ORDER_KEYSPACE, order_counter_key(*document_id));
    }
    let mut writes = Vec::with_capacity(documents.len().saturating_mul(2));
    for document_id in documents {
        let counter = rows.read(APPLIED_ORDER_KEYSPACE, order_counter_key(*document_id))?;
        let next = match counter {
            Some(value) => u64::from_be_bytes(<[u8; 8]>::try_from(&value[..]).map_err(invalid)?),
            None => 0,
        };
        let entry = order_entry_key(*document_id, next);
        let id = ByteView::from(id.to_bytes().to_vec());
        writes.push((APPLIED_ORDER_KEYSPACE, entry, id));
        let counted = ByteView::from(next.saturating_add(1).to_be_bytes().to_vec());
        let counter = order_counter_key(*document_id);
        writes.push((APPLIED_ORDER_KEYSPACE, counter, counted));
    }
    Ok(writes)
}

#[cfg(test)]
mod tests {
    use super::super::fixtures::{config_target, node, realm};
    use super::*;

    // A node that queues from the metadata follow-up stores rows only for metadata work; one that
    // queues every follow-up stores them all.
    #[test]
    fn metadata_wants_work() {
        let metadata = FollowUpNode {
            node_id: node(),
            realm_id: realm(),
            from: AppliedStep::Metadata,
        };
        let config = DocumentReconcileResult {
            targets: vec![config_target()],
            ..DocumentReconcileResult::default()
        };
        assert!(!metadata.wants(&config));
        let created = DocumentReconcileResult {
            targets: vec![DocumentTarget::MetadataCreateEvent {
                document_id: Ulid::from_parts(1, 1),
                event_id: Ulid::from_parts(2, 2),
            }],
            ..DocumentReconcileResult::default()
        };
        assert!(metadata.wants(&created));
        let every = FollowUpNode {
            from: AppliedStep::Usage,
            ..metadata
        };
        assert!(every.wants(&config));
    }
}
