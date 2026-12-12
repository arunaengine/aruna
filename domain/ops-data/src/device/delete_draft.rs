//! Removes one queued authoring draft from the device publish queue.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use aruna_core::calls::{IoCall, IoError, IoResult, Next};
use aruna_core::errors::ConversionError;
use aruna_core::keyspaces::{
    DEVICE_FENCE_KEYSPACE, DEVICE_INTAKE_KEYSPACE, DEVICE_REPLICA_KEYSPACE, METADATA_ACTOR_KEYSPACE,
};
use aruna_core::metadata::{MetadataActor, MetadataBatch};
use aruna_core::operation::{HoldScope, Operation, TransactionMode};
use aruna_core::rows::{PrefixPages, decode, values};
use aruna_core::storage_entries::{metadata_actor_entry, metadata_actor_key};
use craqle::ActorId;
use thiserror::Error;
use ulid::Ulid;

use super::publish_queue::{
    PUBLISH_PAGE_SIZE, PublishEntry, PublishKind, PublishState, publish_key, read_entry,
};
use super::replica::{ReplicaRecord, replica_entry, replica_key};

/// Deletes one queued draft and outputs the deleted entry. An edit is removed under its
/// document's write hold, so no new edit can build on it meanwhile.
#[derive(Debug, PartialEq)]
pub struct DeleteDraftOperation {
    draft_id: Ulid,
    removing: bool,
}

#[derive(Debug, Error, PartialEq)]
pub enum DeleteDraftError {
    #[error(transparent)]
    Io(#[from] IoError),
    #[error(transparent)]
    ConversionError(#[from] ConversionError),
    #[error("queued draft not found")]
    NotFound,
    #[error("the draft is being published; retry once it settles")]
    PublishInFlight,
    #[error("a later queued edit builds on this edit; remove that edit first")]
    DependentEdits,
}

impl DeleteDraftOperation {
    pub fn new(draft_id: Ulid) -> Self {
        Self {
            draft_id,
            removing: false,
        }
    }
}

impl Operation for DeleteDraftOperation {
    type Output = PublishEntry;
    type Error = DeleteDraftError;

    fn first(&mut self) -> Result<Next<PublishEntry>, DeleteDraftError> {
        Ok(Next::Call(read_entry(self.draft_id)))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<PublishEntry>, DeleteDraftError> {
        if self.removing {
            return Ok(Next::Done(
                result.child::<PublishEntry, DeleteDraftError>()??,
            ));
        }
        let [value] = values::<1>(result)?;
        let entry = PublishEntry::from_bytes(&value.ok_or(DeleteDraftError::NotFound)?)?;
        // The kind never changes, so the removal may re-read the entry under this hold.
        let hold = match entry.kind {
            PublishKind::Edit { document_id, .. } => Some(document_id),
            PublishKind::Create => None,
        };
        self.removing = true;
        let remove = RemoveDraftOperation::new(self.draft_id, hold);
        Ok(Next::Call(IoCall::child(remove)))
    }

    fn expected_error(error: &Self::Error) -> bool {
        expected(error)
    }
}

/// Deletes the queued draft and its fence row in one transaction. Discarding an unpublished edit
/// also refuses its change for later edits and stops counting it on the replica.
#[derive(Debug, PartialEq)]
struct RemoveDraftOperation {
    draft_id: Ulid,
    hold: Option<Ulid>,
    step: RemoveStep,
    /// The deleted entry, once it is read.
    entry: Option<Box<PublishEntry>>,
    queue: PrefixPages,
}

/// What the pending call of a removal answers.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum RemoveStep {
    Entry,
    Queue,
    Rows,
    Write,
    Delete,
}

type RemoveTurn = Result<Next<PublishEntry>, DeleteDraftError>;

impl Operation for RemoveDraftOperation {
    type Output = PublishEntry;
    type Error = DeleteDraftError;

    fn hold_scope(&self) -> Option<HoldScope> {
        self.hold.map(HoldScope::DocumentWrite)
    }

    fn first(&mut self) -> RemoveTurn {
        Ok(Next::Call(read_entry(self.draft_id)))
    }

    fn next(&mut self, result: IoResult) -> RemoveTurn {
        match self.step {
            RemoveStep::Entry => self.checked(result),
            RemoveStep::Queue => self.paged(result),
            RemoveStep::Rows => self.settle(result),
            RemoveStep::Write => {
                result.done()?;
                Ok(Next::Call(self.delete()))
            }
            RemoveStep::Delete => {
                result.done()?;
                let entry = self.entry.take().ok_or(IoError::Unfinished)?;
                Ok(Next::Done(*entry))
            }
        }
    }

    fn transaction(&self) -> TransactionMode {
        TransactionMode::Write
    }

    fn expected_error(error: &Self::Error) -> bool {
        expected(error)
    }
}

impl RemoveDraftOperation {
    fn new(draft_id: Ulid, hold: Option<Ulid>) -> Self {
        Self {
            draft_id,
            hold,
            step: RemoveStep::Entry,
            entry: None,
            queue: PrefixPages::new(DEVICE_INTAKE_KEYSPACE, Vec::new(), PUBLISH_PAGE_SIZE),
        }
    }

    fn checked(&mut self, result: IoResult) -> RemoveTurn {
        let [value] = values::<1>(result)?;
        let bytes = value.ok_or(DeleteDraftError::NotFound)?;
        let entry = PublishEntry::from_bytes(&bytes)?;
        // A forward may already have reached a holder, so the outcome
        // must be recorded before the owner can drop the entry.
        if matches!(entry.state, PublishState::Publishing { .. }) {
            return Err(DeleteDraftError::PublishInFlight);
        }
        let discards = unpublished(&entry).is_some();
        // Edits that build on a refused edit are refused with it, so none of them waits for it.
        let dependents = discards && forwardable(&entry);
        self.entry = Some(Box::new(entry));
        match (discards, dependents) {
            (true, true) => {
                self.step = RemoveStep::Queue;
                Ok(Next::Call(self.queue.call()))
            }
            (true, false) => self.rows(),
            (false, _) => Ok(Next::Call(self.delete())),
        }
    }

    /// Refuses the removal while any queued edit still needs the discarded change.
    fn paged(&mut self, result: IoResult) -> RemoveTurn {
        let rows = self.queue.take(result)?;
        let entry = self.entry.as_deref().ok_or(IoError::Unfinished)?;
        let mut others =
            (rows.iter()).filter_map(|(_, bytes)| PublishEntry::from_bytes(bytes).ok());
        if others.any(|other| builds_on(&other, entry)) {
            return Err(DeleteDraftError::DependentEdits);
        }
        if !self.queue.done() {
            return Ok(Next::Call(self.queue.call()));
        }
        self.rows()
    }

    fn rows(&mut self) -> RemoveTurn {
        let entry = self.entry.as_deref().ok_or(IoError::Unfinished)?;
        let (document_id, _) = unpublished(entry).ok_or(IoError::Unfinished)?;
        self.step = RemoveStep::Rows;
        Ok(Next::Call(IoCall::Read(vec![
            (METADATA_ACTOR_KEYSPACE, metadata_actor_key(document_id)),
            (DEVICE_REPLICA_KEYSPACE, replica_key(document_id)),
        ])))
    }

    /// Records the discarded dot as refused, so the next edit starts a fresh actor and drops it
    /// from its base clock, and lowers the replica's count of edits the realm has not seen.
    fn settle(&mut self, result: IoResult) -> RemoveTurn {
        let [actor, replica] = values::<2>(result)?;
        let entry = self.entry.as_deref().ok_or(IoError::Unfinished)?;
        let (_, batch) = unpublished(entry).ok_or(IoError::Unfinished)?;
        let mut writes = Vec::new();
        if let Some(bytes) = actor {
            let mut actor: MetadataActor = decode(&bytes)?;
            actor.reject(batch.actor, batch.counter);
            writes.push(metadata_actor_entry(&actor)?);
        }
        if let Some(bytes) = replica {
            let mut replica = ReplicaRecord::from_bytes(&bytes)?;
            replica.pending_edits = replica.pending_edits.saturating_sub(1);
            writes.push(replica_entry(&replica)?);
        }
        if writes.is_empty() {
            return Ok(Next::Call(self.delete()));
        }
        self.step = RemoveStep::Write;
        Ok(Next::Call(IoCall::Write(writes)))
    }

    fn delete(&mut self) -> IoCall {
        self.step = RemoveStep::Delete;
        let key = publish_key(self.draft_id);
        IoCall::Delete(vec![
            (DEVICE_INTAKE_KEYSPACE, key.clone()),
            (DEVICE_FENCE_KEYSPACE, key),
        ])
    }
}

fn expected(error: &DeleteDraftError) -> bool {
    matches!(
        error,
        DeleteDraftError::NotFound
            | DeleteDraftError::PublishInFlight
            | DeleteDraftError::DependentEdits
    )
}

/// The document and change of an edit the realm has not accepted. A published edit and a create
/// leave nothing on the replica to discard.
fn unpublished(entry: &PublishEntry) -> Option<(Ulid, &MetadataBatch)> {
    match (&entry.kind, &entry.state) {
        (PublishKind::Create, _) | (_, PublishState::Published { .. }) => None,
        (
            PublishKind::Edit {
                document_id, batch, ..
            },
            _,
        ) => Some((*document_id, batch)),
    }
}

/// Whether a drain may still forward the entry.
fn forwardable(entry: &PublishEntry) -> bool {
    !matches!(
        entry.state,
        PublishState::Published { .. }
            | PublishState::Failed {
                retryable: false,
                ..
            }
    )
}

/// Whether `other` is a forwardable edit that needs `entry`'s change: a later dot of the same
/// actor, or a base clock that has seen it.
fn builds_on(other: &PublishEntry, entry: &PublishEntry) -> bool {
    let (Some((document_id, later)), Some((own, discarded))) =
        (unpublished(other), unpublished(entry))
    else {
        return false;
    };
    let seen = later
        .base_clock
        .0
        .get(&ActorId::from_bytes(discarded.actor));
    other.draft_id != entry.draft_id
        && document_id == own
        && forwardable(other)
        && (later.actor == discarded.actor && later.counter > discarded.counter
            || seen.is_some_and(|seen| *seen >= discarded.counter))
}

#[cfg(test)]
mod tests {
    use super::{DeleteDraftError, DeleteDraftOperation, RemoveDraftOperation};
    use crate::device::publish_queue::{PublishEntry, PublishState, publish_entry};
    use crate::device::replica::{DeselectDocumentOperation, ReplicaRecord, replica_entry};
    use crate::tests::device::{context, read_value, record, replica};
    use aruna_core::keyspaces::{DEVICE_REPLICA_KEYSPACE, METADATA_ACTOR_KEYSPACE};
    use aruna_core::metadata::{MetadataActor, MetadataBatch, MetadataBatchSource};
    use aruna_core::storage_entries::{metadata_actor_entry, metadata_actor_key};
    use aruna_core::structs::identity::realm::RealmId;
    use aruna_core::user::id::UserId;
    use aruna_runner::driver::{DriverContext, drive};
    use ulid::Ulid;

    fn entry() -> PublishEntry {
        PublishEntry::new(
            Ulid::generate(),
            UserId::local(Ulid::generate(), RealmId::from_bytes([5u8; 32])),
            Ulid::generate(),
            "/notes".to_string(),
            false,
            "{}".to_string(),
            aruna_core::time::unix_timestamp_millis(),
        )
    }

    async fn store(context: &DriverContext, entry: &PublishEntry) {
        let (key_space, key, value) = publish_entry(entry).unwrap();
        aruna_runner::testing::write_value(&context.storage_handle, key_space, key, value).await;
    }

    const ACTOR: [u8; 32] = [7u8; 32];

    /// A pending edit of `notes` by [`ACTOR`] at `counter`, planned after its dot `seen`.
    fn edit(counter: u64, seen: Option<u64>) -> PublishEntry {
        let mut clock = craqle::VectorClock::default();
        if let Some(seen) = seen {
            clock.0.insert(craqle::ActorId::from_bytes(ACTOR), seen);
        }
        let batch = MetadataBatch {
            graph_iri: record().graph_iri,
            actor: ACTOR,
            counter,
            base_clock: clock,
            ops: Vec::new(),
            timestamp_millis: 0,
        };
        let source = MetadataBatchSource::UpsertDataEntity {
            jsonld: "{}".to_string(),
        };
        let owner = UserId::local(Ulid::generate(), RealmId::from_bytes([5u8; 32]));
        PublishEntry::edit(Ulid::generate(), owner, &record(), batch, source, 1)
    }

    /// Stores the actor and a replica counting `pending` edits, as queued edits leave them.
    async fn store_edited(context: &DriverContext, counter: u64, pending: u32) {
        let actor = MetadataActor {
            document_id: record().document_id,
            actor: ACTOR,
            counter,
            last_event_id: Ulid::generate(),
            rejected: Vec::new(),
        };
        let held = ReplicaRecord {
            pending_edits: pending,
            ..replica()
        };
        for (key_space, key, value) in [
            metadata_actor_entry(&actor).unwrap(),
            replica_entry(&held).unwrap(),
        ] {
            let handle = &context.storage_handle;
            aruna_runner::testing::write_value(handle, key_space, key, value).await;
        }
    }

    async fn pending_edits(context: &DriverContext) -> u32 {
        let key = crate::device::replica::replica_key(record().document_id);
        let bytes = read_value(context, DEVICE_REPLICA_KEYSPACE, key, None).await;
        ReplicaRecord::from_bytes(&bytes.unwrap())
            .unwrap()
            .pending_edits
    }

    async fn stored_actor(context: &DriverContext) -> MetadataActor {
        let key = metadata_actor_key(record().document_id);
        let bytes = read_value(context, METADATA_ACTOR_KEYSPACE, key, None).await;
        postcard::from_bytes(&bytes.unwrap()).unwrap()
    }

    fn node() -> aruna_core::id::NodeId {
        iroh::SecretKey::from_bytes(&[2; 32]).public()
    }

    // The entry and its fence row are deleted in the transaction; a draft in flight stays.
    #[test]
    fn deletes_both_rows() {
        use super::{DEVICE_FENCE_KEYSPACE, DEVICE_INTAKE_KEYSPACE, publish_key, read_entry};
        use aruna_core::calls::{IoCall, IoResult, Next};
        use aruna_core::operation::Operation;
        let entry = entry();
        let (_, _, value) = publish_entry(&entry).unwrap();
        let mut delete = DeleteDraftOperation::new(entry.draft_id);
        assert_eq!(delete.first(), Ok(Next::Call(read_entry(entry.draft_id))));
        let read = IoResult::Values(vec![Some(value.clone())]);
        let remove = RemoveDraftOperation::new(entry.draft_id, None);
        assert_eq!(delete.next(read), Ok(Next::Call(IoCall::child(remove))));

        let mut remove = RemoveDraftOperation::new(entry.draft_id, None);
        assert_eq!(
            remove.transaction(),
            aruna_core::operation::TransactionMode::Write
        );
        assert_eq!(remove.hold_scope(), None);
        remove.first().unwrap();
        let key = publish_key(entry.draft_id);
        let rows = IoCall::Delete(vec![
            (DEVICE_INTAKE_KEYSPACE, key.clone()),
            (DEVICE_FENCE_KEYSPACE, key),
        ]);
        let read = IoResult::Values(vec![Some(value)]);
        assert_eq!(remove.next(read), Ok(Next::Call(rows)));
        assert_eq!(remove.next(IoResult::Done), Ok(Next::Done(entry)));
    }

    // A discarded edit no longer counts as pending, and the next edit cannot depend on it.
    #[tokio::test]
    async fn discards_pending_edit() {
        let (_tempdir, context) = context().await;
        let edit = edit(1, None);
        store(&context, &edit).await;
        store_edited(&context, 1, 1).await;
        let deleted = drive(DeleteDraftOperation::new(edit.draft_id), &context).await;
        assert_eq!(deleted, Ok(edit));
        assert_eq!(pending_edits(&context).await, 0);

        let actor = stored_actor(&context).await;
        assert!(actor.refused(ACTOR, 1));
        let next = MetadataActor::next(Some(&actor), actor.document_id, node(), Ulid::generate());
        assert_ne!(
            next.unwrap().actor,
            ACTOR,
            "the next edit starts a fresh actor"
        );
        let mut clock = craqle::VectorClock::default();
        clock.0.insert(craqle::ActorId::from_bytes(ACTOR), 1);
        actor.strip(&mut clock);
        assert!(
            clock.0.is_empty(),
            "the next edit does not wait for the discarded dot"
        );
        let deselect = DeselectDocumentOperation::new(record().document_id);
        assert!(drive(deselect, &context).await.is_ok());
    }

    // An edit a later queued edit builds on stays until that edit is gone.
    #[tokio::test]
    async fn keeps_needed_edit() {
        let (_tempdir, context) = context().await;
        let (first, second) = (edit(1, None), edit(2, Some(1)));
        store(&context, &first).await;
        store(&context, &second).await;
        store_edited(&context, 2, 2).await;
        assert_eq!(
            drive(DeleteDraftOperation::new(first.draft_id), &context).await,
            Err(DeleteDraftError::DependentEdits)
        );
        assert_eq!(pending_edits(&context).await, 2);
        assert!(!stored_actor(&context).await.refused(ACTOR, 1));

        let removed = drive(DeleteDraftOperation::new(second.draft_id), &context).await;
        assert!(removed.is_ok());
        let removed = drive(DeleteDraftOperation::new(first.draft_id), &context).await;
        assert!(removed.is_ok());
        assert_eq!(pending_edits(&context).await, 0);
    }

    // A refused edit's dependents are refused with it, so it can always be removed.
    #[tokio::test]
    async fn discards_refused_edit() {
        let (_tempdir, context) = context().await;
        let mut refused = edit(1, None);
        refused.state = PublishState::Failed {
            reason: "denied".to_string(),
            retryable: false,
            document_id: Some(record().document_id),
        };
        store(&context, &refused).await;
        store(&context, &edit(2, Some(1))).await;
        store_edited(&context, 2, 2).await;
        let removed = drive(DeleteDraftOperation::new(refused.draft_id), &context).await;
        assert!(removed.is_ok());
        assert_eq!(pending_edits(&context).await, 1);
    }

    #[tokio::test]
    async fn deletes_pending_draft() {
        let (_tempdir, context) = context().await;
        let entry = entry();
        store(&context, &entry).await;
        let deleted = drive(DeleteDraftOperation::new(entry.draft_id), &context)
            .await
            .unwrap();
        assert_eq!(deleted.draft_id, entry.draft_id);
        assert_eq!(
            drive(DeleteDraftOperation::new(entry.draft_id), &context).await,
            Err(DeleteDraftError::NotFound)
        );
    }

    #[tokio::test]
    async fn refuses_publishing_draft() {
        // The forward may already have applied, so the outcome must land first.
        let (_tempdir, context) = context().await;
        let mut entry = entry();
        entry.state = PublishState::Publishing {
            document_id: Ulid::generate(),
            due_at_ms: 0,
            attempts: 1,
        };
        store(&context, &entry).await;
        assert_eq!(
            drive(DeleteDraftOperation::new(entry.draft_id), &context).await,
            Err(DeleteDraftError::PublishInFlight)
        );
    }

    #[tokio::test]
    async fn deletes_failed_draft() {
        let (_tempdir, context) = context().await;
        let mut entry = entry();
        entry.state = PublishState::Failed {
            reason: "group is gone".to_string(),
            retryable: false,
            document_id: None,
        };
        store(&context, &entry).await;
        assert!(
            drive(DeleteDraftOperation::new(entry.draft_id), &context)
                .await
                .is_ok()
        );
    }
}
