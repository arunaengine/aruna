//! Queues one offline authoring draft on the device while the queue limit allows it.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use aruna_core::calls::{IoCall, IoError, IoResult, Next};
use aruna_core::effects::Effect;
use aruna_core::errors::ConversionError;
use aruna_core::events::Event;
use aruna_core::keyspaces::{
    DEVICE_INTAKE_KEYSPACE, DEVICE_REPLICA_KEYSPACE, GRAPH_LIFECYCLE_KEYSPACE,
};
use aruna_core::metadata::{
    GraphLifecycleRecord, MetadataActor, MetadataBatch, MetadataEffect, MetadataEvent,
};
use aruna_core::operation::{Operation, TransactionMode};
use aruna_core::rows::{PrefixPages, decoded, read_row};
use aruna_core::storage_entries::{graph_lifecycle_key, metadata_actor_entry};
use thiserror::Error;

use super::publish_queue::{
    MAX_PUBLISH_ENTRIES, PublishEntry, PublishKind, fence_entry, publish_entry,
};
use super::replica::{ReplicaRecord, mark_edited, replica_entry, replica_key};

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct EnqueueDraftInput {
    pub entry: PublishEntry,
}

/// Counts the queue and writes the entry, its fence row, the advanced actor and the edited
/// replica's count in one transaction while the queue holds fewer than [`MAX_PUBLISH_ENTRIES`].
/// An edit changes the local graph in the same transaction.
#[derive(Clone, Debug, PartialEq)]
pub struct EnqueueDraftOperation {
    input: EnqueueDraftInput,
    /// The edit's advanced CRDT actor, stored atomically with the entry.
    actor: Option<MetadataActor>,
    /// The replica the edit changes; its count of pending edits rises with the entry.
    replica: Option<ReplicaRecord>,
    /// The edit as the local graph takes it.
    batch: Option<MetadataBatch>,
    /// Issue time of the token that authored the entry, stored atomically with it.
    issued_at: u64,
    step: EnqueueStep,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum EnqueueStep {
    /// The staged edit, which begins the transaction.
    Merge,
    /// Whether the graph was deleted.
    Alive,
    Count,
    Replica,
    Write,
}

#[derive(Debug, Error, PartialEq)]
pub enum EnqueueDraftError {
    #[error(transparent)]
    Io(#[from] IoError),
    #[error(transparent)]
    ConversionError(#[from] ConversionError),
    #[error("a queued draft needs a document path")]
    MissingPath,
    #[error("a queued draft needs an RO-Crate payload")]
    MissingPayload,
    #[error("the authoring queue already holds the maximum of {limit} drafts")]
    QueueFull { limit: usize },
    #[error("the local graph did not take the edit: {0}")]
    Refused(String),
}

impl EnqueueDraftOperation {
    pub fn new(input: EnqueueDraftInput) -> Self {
        Self {
            input,
            actor: None,
            replica: None,
            batch: None,
            issued_at: 0,
            step: EnqueueStep::Count,
        }
    }

    pub fn with_actor(mut self, actor: MetadataActor) -> Self {
        self.actor = Some(actor);
        self
    }

    /// Counts the edit onto the stored replica, or onto `replica` when no row is readable.
    pub fn with_replica(mut self, replica: ReplicaRecord) -> Self {
        self.replica = Some(replica);
        self
    }

    /// Merges `batch` into the local graph with the commit that queues the entry.
    pub fn with_batch(mut self, batch: MetadataBatch) -> Self {
        self.batch = Some(batch);
        self
    }

    pub fn with_fence(mut self, issued_at: u64) -> Self {
        self.issued_at = issued_at;
        self
    }

    fn merge(&mut self, batch: MetadataBatch) -> IoCall {
        self.step = EnqueueStep::Merge;
        let merge = MetadataEffect::MergeBatch {
            graph_iri: batch.graph_iri.clone(),
            batch,
        };
        let stage = MetadataEffect::StageGraphs {
            changes: vec![merge],
            records: Vec::new(),
        };
        IoCall::from(Effect::Metadata(stage))
    }

    fn merged(&mut self, result: IoResult) -> Result<IoCall, EnqueueDraftError> {
        let answer = match result.event()? {
            Event::Metadata(MetadataEvent::GraphsStaged { mut answers, .. }) => answers.pop(),
            Event::Metadata(event) => Some(event),
            _ => None,
        };
        match answer {
            Some(MetadataEvent::BatchMerged { graph_iri, .. }) => {
                self.step = EnqueueStep::Alive;
                let key = graph_lifecycle_key(&graph_iri);
                Ok(read_row(GRAPH_LIFECYCLE_KEYSPACE, key))
            }
            other => Err(EnqueueDraftError::Refused(format!("{other:?}"))),
        }
    }

    fn write(&mut self) -> Result<IoCall, EnqueueDraftError> {
        let mut writes = vec![
            publish_entry(&self.input.entry)?,
            fence_entry(self.input.entry.draft_id, self.issued_at),
        ];
        if let Some(actor) = &self.actor {
            writes.push(metadata_actor_entry(actor)?);
        }
        if let Some(replica) = &mut self.replica {
            mark_edited(replica);
            writes.push(replica_entry(replica)?);
        }
        self.step = EnqueueStep::Write;
        Ok(IoCall::Write(writes))
    }
}

/// The page that counts the queued entries up to the limit.
fn count_call() -> IoCall {
    PrefixPages::new(DEVICE_INTAKE_KEYSPACE, Vec::new(), MAX_PUBLISH_ENTRIES).call()
}

impl Operation for EnqueueDraftOperation {
    type Output = PublishEntry;
    type Error = EnqueueDraftError;

    fn first(&mut self) -> Result<Next<PublishEntry>, EnqueueDraftError> {
        if self.input.entry.document_path.trim().is_empty() {
            return Err(EnqueueDraftError::MissingPath);
        }
        // An edit carries its submission in the kind; only a create authors the
        // crate text this field holds.
        if matches!(self.input.entry.kind, PublishKind::Create)
            && self.input.entry.jsonld.trim().is_empty()
        {
            return Err(EnqueueDraftError::MissingPayload);
        }
        Ok(Next::Call(match self.batch.take() {
            Some(batch) => self.merge(batch),
            None => count_call(),
        }))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<PublishEntry>, EnqueueDraftError> {
        match self.step {
            EnqueueStep::Merge => Ok(Next::Call(self.merged(result)?)),
            EnqueueStep::Alive => {
                let lifecycle: Option<GraphLifecycleRecord> = decoded(result)?;
                if lifecycle.is_some_and(|lifecycle| lifecycle.is_deleted()) {
                    let reason = "the document is deleted".to_string();
                    return Err(EnqueueDraftError::Refused(reason));
                }
                self.step = EnqueueStep::Count;
                Ok(Next::Call(count_call()))
            }
            EnqueueStep::Count => {
                let (rows, _) = result.page()?;
                if rows.len() >= MAX_PUBLISH_ENTRIES {
                    return Err(EnqueueDraftError::QueueFull {
                        limit: MAX_PUBLISH_ENTRIES,
                    });
                }
                let Some(replica) = &self.replica else {
                    return Ok(Next::Call(self.write()?));
                };
                let key = replica_key(replica.document_id);
                self.step = EnqueueStep::Replica;
                Ok(Next::Call(read_row(DEVICE_REPLICA_KEYSPACE, key)))
            }
            EnqueueStep::Replica => {
                let stored =
                    (result.value()?).and_then(|bytes| ReplicaRecord::from_bytes(&bytes).ok());
                self.replica = stored.or_else(|| self.replica.take());
                Ok(Next::Call(self.write()?))
            }
            EnqueueStep::Write => {
                result.done()?;
                Ok(Next::Done(self.input.entry.clone()))
            }
        }
    }

    fn transaction(&self) -> TransactionMode {
        TransactionMode::Write
    }

    fn expected_error(error: &Self::Error) -> bool {
        matches!(
            error,
            EnqueueDraftError::MissingPath
                | EnqueueDraftError::MissingPayload
                | EnqueueDraftError::QueueFull { .. }
        )
    }
}

#[cfg(test)]
mod tests {
    use super::{EnqueueDraftError, EnqueueDraftInput, EnqueueDraftOperation};
    use crate::device::publish_queue::{MAX_PUBLISH_ENTRIES, PublishEntry, publish_entry};
    use crate::tests::device::context;
    use aruna_core::effects::StorageEffect;
    use aruna_core::structs::identity::realm::RealmId;
    use aruna_core::user::id::UserId;
    use aruna_runner::driver::{DriverContext, drive};
    use ulid::Ulid;

    fn owner() -> UserId {
        UserId::local(Ulid::generate(), RealmId::from_bytes([9u8; 32]))
    }

    fn entry(owner: UserId) -> PublishEntry {
        PublishEntry::new(
            Ulid::generate(),
            owner,
            Ulid::generate(),
            "/reports/january".to_string(),
            false,
            r#"{"@graph":[]}"#.to_string(),
            aruna_core::time::unix_timestamp_millis(),
        )
    }

    async fn enqueue(
        context: &DriverContext,
        entry: PublishEntry,
    ) -> Result<PublishEntry, EnqueueDraftError> {
        drive(
            EnqueueDraftOperation::new(EnqueueDraftInput { entry }),
            context,
        )
        .await
    }

    // The queue is counted, then the entry and its fence row are written in the transaction.
    #[test]
    fn counts_then_writes() {
        use super::count_call;
        use crate::device::publish_queue::fence_entry;
        use aruna_core::calls::{IoCall, IoResult, Next};
        use aruna_core::operation::Operation;
        let queued = entry(owner());
        let mut enqueue = EnqueueDraftOperation::new(EnqueueDraftInput {
            entry: queued.clone(),
        })
        .with_fence(7);
        assert_eq!(
            enqueue.transaction(),
            aruna_core::operation::TransactionMode::Write
        );
        assert_eq!(enqueue.first(), Ok(Next::Call(count_call())));
        let rows = IoCall::Write(vec![
            publish_entry(&queued).unwrap(),
            fence_entry(queued.draft_id, 7),
        ]);
        let empty = IoResult::Page {
            rows: Vec::new(),
            next: None,
        };
        assert_eq!(enqueue.next(empty), Ok(Next::Call(rows)));
        assert_eq!(enqueue.next(IoResult::Done), Ok(Next::Done(queued)));
    }

    // The replica's count of pending edits commits with the queued edit, on top of the stored
    // count, so no crash between them leaves an edit the replica does not know about.
    #[tokio::test]
    async fn edit_counts_atomically() {
        use crate::device::replica::{ReplicaOrigin, ReplicaRecord};
        use crate::device::replica_store::{read_replica, store_replica};
        use aruna_core::calls::{IoCall, IoResult, Next};
        use aruna_core::operation::Operation;
        let (_tempdir, context) = context().await;
        let document_id = Ulid::generate();
        let read = ReplicaRecord::new(
            document_id,
            Ulid::generate(),
            "notes".to_string(),
            ReplicaOrigin::Realm,
        );
        let mut stored = read.clone();
        stored.pending_edits = 1;
        drive(store_replica(&stored), &context).await.unwrap();
        let queued = entry(owner());
        let input = EnqueueDraftInput { entry: queued };
        let enqueue = EnqueueDraftOperation::new(input).with_replica(read);

        let mut steps = enqueue.clone();
        steps.first().unwrap();
        let empty = IoResult::Page {
            rows: Vec::new(),
            next: None,
        };
        steps.next(empty).unwrap();
        let row = stored.to_bytes().unwrap().into();
        let Ok(Next::Call(IoCall::Write(rows))) = steps.next(IoResult::Values(vec![Some(row)]))
        else {
            panic!("the entry and the replica are written");
        };
        assert_eq!(
            rows.len(),
            3,
            "one write holds the entry, fence and replica"
        );

        drive(enqueue, &context).await.unwrap();
        let counted = drive(read_replica(document_id), &context).await.unwrap();
        assert_eq!(counted.unwrap().pending_edits, 2);
    }

    #[tokio::test]
    async fn queues_offline_draft() {
        let (_tempdir, context) = context().await;
        let queued = enqueue(&context, entry(owner())).await.unwrap();
        assert!(queued.is_due(queued.created_at_ms));
    }

    #[tokio::test]
    async fn rejects_empty_draft() {
        let (_tempdir, context) = context().await;
        let mut blank = entry(owner());
        blank.document_path = "  ".to_string();
        assert_eq!(
            enqueue(&context, blank).await,
            Err(EnqueueDraftError::MissingPath)
        );
        let mut empty = entry(owner());
        empty.jsonld = String::new();
        assert_eq!(
            enqueue(&context, empty).await,
            Err(EnqueueDraftError::MissingPayload)
        );
    }

    #[tokio::test]
    async fn refuses_full_queue() {
        // The cap is a device-local backlog bound, not a realm quota.
        let (_tempdir, context) = context().await;
        let owner = owner();
        for _ in 0..MAX_PUBLISH_ENTRIES {
            let (key_space, key, value) = publish_entry(&entry(owner)).unwrap();
            context
                .storage_handle
                .send_storage_effect(StorageEffect::Write {
                    key_space,
                    key,
                    value,
                    txn_id: None,
                })
                .await;
        }
        assert_eq!(
            enqueue(&context, entry(owner)).await,
            Err(EnqueueDraftError::QueueFull {
                limit: MAX_PUBLISH_ENTRIES
            })
        );
    }
}
