//! Writes one document to the sync outbox and arms the outbox drain.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use aruna_core::calls::{IoCall, IoError, IoResult, Next};
use aruna_core::document::{
    DocumentChange, DocumentChangeKind, DocumentOutboxEvent, DocumentSyncRevision, DocumentTarget,
};
use aruna_core::errors::{ConversionError, StorageError};
use aruna_core::events::Event;
use aruna_core::id::NodeId;
use aruna_core::keyspaces::SYNC_REVISION_KEYSPACE;
use aruna_core::metadata::{GraphLifecycleRecord, MetadataEventRecord, MetadataLifecycleRecord};
use aruna_core::operation::{Operation, TransactionMode};
use aruna_core::repository::link::RepositoryLink;
use aruna_core::rows::values;
use aruna_core::storage_entries::{
    lifecycle_revision_change, sync_revision_entry, sync_revision_key,
};
use aruna_core::structs::identity::user::vault::{UserKeyRecord, VaultRevision};
use aruna_core::structs::persistent_id::{PersistentIdMapping, persistent_id_change};
use aruna_core::structs::placement::policy::document::{
    PlacementPolicyDocument, placement_policy_change,
};
use aruna_core::structs::placement::record::PlacementRef;
use aruna_core::task::TaskEvent;
use aruna_core::types::Value;
use thiserror::Error;
use ulid::Ulid;

use crate::sync::outbox::record::{
    new_identified_record, outbox_write_entry, schedule_drain_effect,
};

#[derive(Debug, Error, PartialEq)]
pub enum AnnounceTopicError {
    #[error(transparent)]
    StorageError(#[from] StorageError),
    #[error(transparent)]
    ConversionError(#[from] ConversionError),
    #[error("document sync failed: {0}")]
    DocumentSync(String),
    #[error(transparent)]
    Io(IoError),
}

impl From<IoError> for AnnounceTopicError {
    fn from(error: IoError) -> Self {
        match error {
            IoError::Storage(error) => Self::StorageError(error),
            other => Self::Io(other),
        }
    }
}

/// Writes `document` to the sync outbox for `peers` with its revision change, then arms the
/// outbox drain; a missing document has nothing to announce.
#[derive(Debug, PartialEq)]
pub struct AnnounceTopicOperation {
    announce: WriteAnnounceOperation,
    scheduling: bool,
}

impl Operation for AnnounceTopicOperation {
    type Output = ();
    type Error = AnnounceTopicError;

    fn first(&mut self) -> Result<Next<()>, AnnounceTopicError> {
        let seed = self.announce.document.storage_key();
        Ok(Next::Call(IoCall::retry(self.announce.clone(), &seed)))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<()>, AnnounceTopicError> {
        if !self.scheduling {
            if !result.child::<bool, AnnounceTopicError>()?? {
                return Ok(Next::Done(()));
            }
            self.scheduling = true;
            let schedule = Box::new(schedule_drain_effect());
            return Ok(Next::Call(IoCall::Effect(schedule)));
        }
        let IoResult::Event(event) = result else {
            return Err(unexpected(result.label()));
        };
        match *event {
            Event::Task(TaskEvent::TimerScheduled { .. }) => Ok(Next::Done(())),
            Event::Task(TaskEvent::Error { message, .. }) => Err(AnnounceTopicError::DocumentSync(
                format!("durable document sync scheduling failed: {message}"),
            )),
            other => Err(unexpected(other.label())),
        }
    }
}

impl AnnounceTopicOperation {
    pub fn new(
        document: DocumentTarget,
        local_node_id: NodeId,
        peers: Vec<NodeId>,
        placement: PlacementRef,
        allow_genesis: bool,
    ) -> Self {
        Self {
            announce: WriteAnnounceOperation {
                document,
                local_node_id,
                peers,
                placement,
                allow_genesis,
                now_ms: 0,
                writing: false,
            },
            scheduling: false,
        }
    }
}

/// Reads the document and queues it in one transaction, so the newest revision is never
/// announced with older bytes. Answers whether there was a document.
#[derive(Clone, Debug, PartialEq)]
struct WriteAnnounceOperation {
    document: DocumentTarget,
    local_node_id: NodeId,
    peers: Vec<NodeId>,
    placement: PlacementRef,
    allow_genesis: bool,
    /// The run's time, the revision of single-writer documents.
    now_ms: u64,
    writing: bool,
}

impl Operation for WriteAnnounceOperation {
    type Output = bool;
    type Error = AnnounceTopicError;

    fn transaction(&self) -> TransactionMode {
        TransactionMode::Write
    }

    fn first(&mut self) -> Result<Next<bool>, AnnounceTopicError> {
        let document = (
            self.document.storage_keyspace(),
            self.document.storage_key(),
        );
        let last = (SYNC_REVISION_KEYSPACE, sync_revision_key(&self.document));
        Ok(Next::Call(IoCall::Read(vec![document, last])))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<bool>, AnnounceTopicError> {
        if self.writing {
            result.done()?;
            return Ok(Next::Done(true));
        }
        match values::<2>(result)? {
            [Some(bytes), last] => self.write_outbox(bytes, last),
            [None, _] => Ok(Next::Done(false)),
        }
    }

    fn stamp(&mut self, now_ms: u64) {
        self.now_ms = now_ms;
    }
}

impl WriteAnnounceOperation {
    fn write_outbox(
        &mut self,
        bytes: Value,
        last: Option<Value>,
    ) -> Result<Next<bool>, AnnounceTopicError> {
        let bytes = bytes.to_vec();
        let mut change = self.document_upsert_change(&self.document, &bytes)?;
        let mut outbox_id = self.derived_id(b"outbox", &bytes);
        let mut rows = Vec::new();
        if let DocumentTarget::NodeUsage { .. } | DocumentTarget::WatchInterest { .. } =
            self.document
        {
            // Peers skip a lower number, so a clock that was set back must not lower it.
            let last = last.and_then(|row| postcard::from_bytes::<DocumentChange>(&row).ok());
            let next = last.map_or(0, |last| last.current.generation.saturating_add(1));
            change.current.generation = change.current.generation.max(next);
            // The time may stand still, and the publisher takes an id it knows for done.
            outbox_id = self.derived_id(&change.current.generation.to_be_bytes(), &bytes);
            rows.push(sync_revision_entry(&self.document, &change)?);
        }
        // Announce only ever emits Upsert here, so the record mirrors the
        // change's placement; the admin fallback is unused.
        let record = new_identified_record(
            outbox_id,
            self.local_node_id,
            self.document.clone(),
            self.peers.clone(),
            DocumentOutboxEvent::Upsert { bytes, change },
            PlacementRef::NIL,
            self.allow_genesis,
        );
        rows.push(outbox_write_entry(&record).map_err(ConversionError::from)?);
        self.writing = true;
        Ok(Next::Call(IoCall::Write(rows)))
    }

    /// An id from the run's time and a hash of `kind`, this node, the document and its bytes:
    /// unique per content and millisecond, without a random input.
    fn derived_id(&self, kind: &[u8], bytes: &[u8]) -> Ulid {
        let mut hasher = blake3::Hasher::new();
        hasher.update(kind);
        hasher.update(self.local_node_id.as_bytes());
        hasher.update(self.document.storage_key().as_ref());
        hasher.update(bytes);
        let mut random = [0u8; 16];
        random.copy_from_slice(&hasher.finalize().as_bytes()[..16]);
        Ulid::from_parts(self.now_ms, u128::from_be_bytes(random))
    }

    fn document_upsert_change(
        &self,
        document: &DocumentTarget,
        bytes: &[u8],
    ) -> Result<DocumentChange, AnnounceTopicError> {
        match document {
            DocumentTarget::Group { .. }
            | DocumentTarget::GroupAuthorization { .. }
            | DocumentTarget::RealmAuthorization { .. }
            | DocumentTarget::RealmConfig { .. }
            | DocumentTarget::User { .. } => Err(AnnounceTopicError::DocumentSync(
                "whole-document admin sync is unsupported; admin documents must sync as operations"
                    .to_string(),
            )),
            DocumentTarget::WatchSubscription { .. } => Err(AnnounceTopicError::DocumentSync(
                "watch subscriptions must sync through atomic watch CRUD outbox records"
                    .to_string(),
            )),
            DocumentTarget::EmailPreference { .. } | DocumentTarget::WebhookSubscription { .. } => {
                Err(AnnounceTopicError::DocumentSync(
                    "notification settings sync only through their settings outbox records"
                        .to_string(),
                ))
            }
            DocumentTarget::OwnerSecret { .. } => Err(AnnounceTopicError::DocumentSync(
                "owner secrets sync only through their register outbox records".to_string(),
            )),
            DocumentTarget::MetadataRegistry { .. } => Err(AnnounceTopicError::DocumentSync(
                "registry entries come from the events of their documents".to_string(),
            )),
            DocumentTarget::MetadataCreateEvent {
                document_id,
                event_id,
            } => {
                let record: MetadataEventRecord = postcard::from_bytes(bytes)
                    .map_err(|error| AnnounceTopicError::ConversionError(error.into()))?;
                if record.record.document_id != *document_id || record.event_id != *event_id {
                    return Err(AnnounceTopicError::DocumentSync(format!(
                        "metadata create-event target {document_id}/{event_id} does not match payload {}/{}",
                        record.record.document_id, record.event_id
                    )));
                }
                Ok(DocumentChange {
                    base: None,
                    current: DocumentSyncRevision {
                        generation: record.record.updated_at_ms,
                        event_id: record.event_id,
                        actor: record.node_id,
                        updated_at_ms: record.occurred_at_ms,
                    },
                    kind: DocumentChangeKind::Upsert,
                    placement: self.placement,
                })
            }
            DocumentTarget::GitRecord {
                document_id,
                event_id,
            } => {
                let record: aruna_core::git::GitRecord = postcard::from_bytes(bytes)
                    .map_err(|error| AnnounceTopicError::ConversionError(error.into()))?;
                if record.document_id != *document_id || record.event_id != *event_id {
                    return Err(AnnounceTopicError::DocumentSync(format!(
                        "Git record target {document_id}/{event_id} does not match payload {}/{}",
                        record.document_id, record.event_id
                    )));
                }
                Ok(aruna_core::git::record_change(&record))
            }
            DocumentTarget::GitPack {
                document_id,
                sha256,
            } => {
                let pack: aruna_core::git::GitPackRecord = postcard::from_bytes(bytes)
                    .map_err(|error| AnnounceTopicError::ConversionError(error.into()))?;
                if pack.document_id != *document_id || !pack.valid(sha256) {
                    return Err(AnnounceTopicError::DocumentSync(format!(
                        "Git pack target of {document_id} does not match its payload"
                    )));
                }
                Ok(pack.change())
            }
            DocumentTarget::MetadataDocumentLifecycle { document_id } => {
                let record: MetadataLifecycleRecord = postcard::from_bytes(bytes)
                    .map_err(|error| AnnounceTopicError::ConversionError(error.into()))?;
                if record.document_id() != *document_id {
                    return Err(AnnounceTopicError::DocumentSync(format!(
                        "metadata document lifecycle target {document_id} does not match payload document {}",
                        record.document_id()
                    )));
                }
                Ok(lifecycle_revision_change(
                    &record,
                    self.local_node_id,
                    self.placement,
                ))
            }
            DocumentTarget::MetadataGraphLifecycle { graph_iri } => {
                let record: GraphLifecycleRecord = postcard::from_bytes(bytes)
                    .map_err(|error| AnnounceTopicError::ConversionError(error.into()))?;
                if record.graph_iri != *graph_iri {
                    return Err(AnnounceTopicError::DocumentSync(format!(
                        "metadata graph lifecycle target `{graph_iri}` does not match payload graph `{}`",
                        record.graph_iri
                    )));
                }
                Ok(DocumentChange {
                    base: None,
                    current: DocumentSyncRevision {
                        generation: record.updated_at_ms,
                        event_id: self.derived_id(b"event", bytes),
                        actor: self.local_node_id,
                        updated_at_ms: record.updated_at_ms,
                    },
                    kind: DocumentChangeKind::Upsert,
                    placement: self.placement,
                })
            }
            DocumentTarget::PersistentIdMapping { document_id } => {
                let mapping = PersistentIdMapping::from_bytes(bytes)
                    .map_err(AnnounceTopicError::ConversionError)?;
                if mapping.target != *document_id {
                    return Err(AnnounceTopicError::DocumentSync(format!(
                        "persistent id mapping target {document_id} does not match payload document {}",
                        mapping.target
                    )));
                }
                Ok(persistent_id_change(&mapping, self.placement))
            }
            DocumentTarget::PlacementPolicy { policy_id } => {
                let document = PlacementPolicyDocument::from_bytes(bytes)
                    .map_err(AnnounceTopicError::ConversionError)?;
                if document.policy_id() != *policy_id {
                    return Err(AnnounceTopicError::DocumentSync(format!(
                        "placement policy target {policy_id} does not match payload policy {}",
                        document.policy_id()
                    )));
                }
                Ok(placement_policy_change(&document, self.placement))
            }
            DocumentTarget::RepositoryLink {
                document_id,
                link_id,
            } => {
                let link = RepositoryLink::from_bytes(bytes)
                    .map_err(AnnounceTopicError::ConversionError)?;
                if link.document_id != *document_id || link.link_id != *link_id {
                    return Err(AnnounceTopicError::DocumentSync(format!(
                        "repository link target {document_id}/{link_id} does not match its payload"
                    )));
                }
                Ok(link.sync_change(self.placement))
            }
            DocumentTarget::VaultRevision { .. } => {
                let revision = VaultRevision::from_bytes(bytes)
                    .map_err(AnnounceTopicError::ConversionError)?;
                if revision.target() != *document {
                    return Err(AnnounceTopicError::DocumentSync(
                        "vault revision target does not match its payload".to_string(),
                    ));
                }
                Ok(revision.sync_change())
            }
            DocumentTarget::UserKey { .. } => {
                let record = UserKeyRecord::from_bytes(bytes)
                    .map_err(AnnounceTopicError::ConversionError)?;
                if record.target() != *document {
                    return Err(AnnounceTopicError::DocumentSync(
                        "user key target does not match its payload".to_string(),
                    ));
                }
                Ok(record.sync_change())
            }
            // Single-writer upserts need only this node's monotonic wall-clock generation.
            DocumentTarget::NodeUsage { .. }
            | DocumentTarget::WatchInterest { .. }
            | DocumentTarget::NodeInfo { .. } => Ok(DocumentChange {
                base: None,
                current: DocumentSyncRevision {
                    generation: self.now_ms,
                    event_id: self.derived_id(b"event", bytes),
                    actor: self.local_node_id,
                    updated_at_ms: self.now_ms,
                },
                kind: DocumentChangeKind::Upsert,
                placement: self.placement,
            }),
        }
    }
}

fn unexpected(got: &'static str) -> AnnounceTopicError {
    AnnounceTopicError::Io(IoError::Unexpected {
        expected: "TaskEvent::TimerScheduled",
        got,
    })
}

#[cfg(test)]
mod pure_tests {
    use super::*;

    use aruna_core::document::{DocumentEvent, DocumentOutboxRecord};
    use aruna_core::document_apply::events::ApplyEventPlan;
    use aruna_core::keyspaces::SYNC_OUTBOX_KEYSPACE;
    use aruna_core::row_plan::PlanOperation;
    use aruna_core::structs::execution::notification_watch::{
        WatchEventKind, WatchEventMask, WatchInterestDigest,
    };
    use aruna_core::structs::identity::realm::RealmId;
    use aruna_core::structs::sync_quarantine::SyncQuarantineIdentity;
    use aruna_core::types::GroupId;
    use aruna_core::user::id::UserId;
    use aruna_runner::driver::{drive, drive_retry};
    use aruna_runner::testing::{
        read_value, run_between, scan_prefix, test_context, write_entries,
    };
    use aruna_storage::storage::handle::StorageHandle;
    use aruna_storage::storage::memory::MemoryStorage;
    use std::time::Duration;

    fn local_node_id() -> NodeId {
        iroh::SecretKey::from_bytes(&[1u8; 32]).public()
    }

    fn read(value: Option<Vec<u8>>) -> IoResult {
        IoResult::Values(vec![value.map(Value::from), None])
    }

    fn announce(
        document: DocumentTarget,
        local_node_id: NodeId,
        peers: Vec<NodeId>,
        placement: PlacementRef,
        allow_genesis: bool,
    ) -> WriteAnnounceOperation {
        AnnounceTopicOperation::new(document, local_node_id, peers, placement, allow_genesis)
            .announce
    }

    fn written_record(next: Result<Next<bool>, AnnounceTopicError>) -> DocumentOutboxRecord {
        let Ok(Next::Call(IoCall::Write(rows))) = next else {
            panic!("expected one outbox write");
        };
        let [(space, _, value)] = rows.as_slice() else {
            panic!("expected one outbox row");
        };
        assert_eq!(*space, SYNC_OUTBOX_KEYSPACE);
        postcard::from_bytes(value.as_ref()).expect("outbox record decodes")
    }

    fn lifecycle() -> (DocumentTarget, Vec<u8>) {
        let lifecycle = GraphLifecycleRecord::deleted(
            "urn:graph:placed-announce".to_string(),
            RealmId::from_bytes([2u8; 32]),
            GroupId::generate(),
            Ulid::from_parts(2, 2),
            42,
        );
        let document = DocumentTarget::MetadataGraphLifecycle {
            graph_iri: lifecycle.graph_iri.clone(),
        };
        let bytes = postcard::to_allocvec(&lifecycle).expect("lifecycle serializes");
        (document, bytes)
    }

    #[test]
    fn announce_stamps_placement() {
        let (document, bytes) = lifecycle();
        let placement = PlacementRef {
            strategy_id: Ulid::from_bytes([8; 16]),
            shard: 5,
        };
        for allow_genesis in [false, true] {
            let mut operation = announce(
                document.clone(),
                local_node_id(),
                Vec::new(),
                placement,
                allow_genesis,
            );
            let row = (document.storage_keyspace(), document.storage_key());
            let last = (SYNC_REVISION_KEYSPACE, sync_revision_key(&document));
            let call = IoCall::Read(vec![row, last]);
            assert_eq!(operation.first(), Ok(Next::Call(call)));
            let record = written_record(operation.next(read(Some(bytes.clone()))));
            assert_eq!(record.target, document);
            assert_eq!(record.allow_genesis, allow_genesis);
            let DocumentOutboxEvent::Upsert {
                bytes: actual,
                change,
            } = record.event
            else {
                panic!("expected revisioned upsert");
            };
            assert_eq!(actual, bytes);
            assert_eq!(change.kind, DocumentChangeKind::Upsert);
            assert_eq!(change.placement, placement);
            assert_eq!(operation.next(IoResult::Done), Ok(Next::Done(true)));
        }
    }

    #[test]
    fn stamps_single_writer() {
        let realm_id = RealmId::from_bytes([2u8; 32]);
        let node_id = local_node_id();
        let document = DocumentTarget::NodeInfo { realm_id, node_id };
        let mut operation = announce(document, node_id, Vec::new(), PlacementRef::NIL, false);
        operation.stamp(77);
        let record = written_record(operation.next(read(Some(b"info".to_vec()))));
        assert_eq!(record.outbox_id.timestamp_ms(), 77);
        let DocumentOutboxEvent::Upsert { change, .. } = record.event else {
            panic!("expected revisioned upsert");
        };
        assert_eq!(change.current.generation, 77);
        assert_eq!(change.current.updated_at_ms, 77);
        assert_eq!(change.current.event_id.timestamp_ms(), 77);
        assert_ne!(change.current.event_id, record.outbox_id);
    }

    #[test]
    fn ids_follow_inputs() {
        let realm_id = RealmId::from_bytes([2u8; 32]);
        let node_id = local_node_id();
        let document = DocumentTarget::NodeInfo { realm_id, node_id };
        let outbox_id = |now_ms: u64, bytes: &[u8]| {
            let mut operation = announce(
                document.clone(),
                node_id,
                Vec::new(),
                PlacementRef::NIL,
                false,
            );
            operation.stamp(now_ms);
            written_record(operation.next(read(Some(bytes.to_vec())))).outbox_id
        };
        assert_eq!(outbox_id(5, b"a"), outbox_id(5, b"a"));
        assert_ne!(outbox_id(5, b"a"), outbox_id(5, b"b"));
        assert_ne!(outbox_id(5, b"a"), outbox_id(6, b"a"));
    }

    #[test]
    fn missing_document_ends() {
        let (document, _) = lifecycle();
        let mut operation = announce(
            document,
            local_node_id(),
            Vec::new(),
            PlacementRef::NIL,
            true,
        );
        assert_eq!(operation.next(read(None)), Ok(Next::Done(false)));
    }

    #[test]
    fn admin_refuses_announce() {
        let realm_id = RealmId::from_bytes([2u8; 32]);
        let group_id = GroupId::generate();
        let user_id = UserId::local(Ulid::from_bytes([3u8; 16]), realm_id);
        let admin_targets = [
            DocumentTarget::Group { group_id },
            DocumentTarget::GroupAuthorization { group_id },
            DocumentTarget::RealmAuthorization { realm_id },
            DocumentTarget::RealmConfig { realm_id },
            DocumentTarget::User { user_id },
        ];

        for target in admin_targets {
            assert!(target.is_admin_document(), "misclassified {target:?}");
            let mut operation = announce(
                target.clone(),
                local_node_id(),
                Vec::new(),
                PlacementRef::NIL,
                true,
            );
            let whole = read(Some(b"whole admin document".to_vec()));
            assert!(
                matches!(
                    operation.next(whole),
                    Err(AnnounceTopicError::DocumentSync(error))
                        if error.contains("admin documents must sync as operations")
                ),
                "whole-document announce must refuse {target:?}"
            );
        }
    }

    // A queued document arms the drain; a missing one has nothing to announce.
    #[test]
    fn queued_document_drains() {
        let queued = |found: bool| {
            let answer = Ok::<_, AnnounceTopicError>(found);
            IoResult::Child(aruna_core::calls::ChildOutcome::new(answer))
        };
        let operation = || {
            let (document, _) = lifecycle();
            let placement = PlacementRef::NIL;
            AnnounceTopicOperation::new(document, local_node_id(), Vec::new(), placement, true)
        };
        assert_eq!(operation().next(queued(false)), Ok(Next::Done(())));
        let schedule = IoCall::Effect(Box::new(schedule_drain_effect()));
        let mut scheduled = operation();
        let armed = scheduled.next(queued(true));
        assert_eq!(armed, Ok(Next::Call(schedule)));
        let timer = Event::Task(TaskEvent::TimerScheduled {
            key: aruna_core::task::TaskKey::DrainSyncOutbox,
            after: Duration::ZERO,
        });
        let timer = IoResult::Event(Box::new(timer));
        assert_eq!(scheduled.next(timer), Ok(Next::Done(())));

        let mut refused = operation();
        refused.next(queued(true)).unwrap();
        let error = Event::Task(TaskEvent::Error {
            key: None,
            message: "no task handle".to_string(),
        });
        assert!(matches!(
            refused.next(IoResult::Event(Box::new(error))),
            Err(AnnounceTopicError::DocumentSync(_))
        ));
        assert!(matches!(
            operation().next(IoResult::Done),
            Err(AnnounceTopicError::Io(IoError::Unexpected { .. }))
        ));
    }

    /// The two digests a node announces at 2,000 and, after its clock was set back, at 1,000.
    async fn announce_digests(storage: &StorageHandle) -> [(Vec<u8>, DocumentChange); 2] {
        let mut announced = Vec::new();
        for (now_ms, path) in [(2_000, "/first/**"), (1_000, "/second/**")] {
            let (target, bytes) = (interest_target(), digest(path));
            let row = (target.storage_keyspace(), target.storage_key());
            write_entries(storage, vec![(row.0, row.1, bytes.clone().into())]).await;
            let placement = PlacementRef::NIL;
            let mut operation = announce(target, local_node_id(), Vec::new(), placement, false);
            operation.stamp(now_ms);
            let Ok(Next::Call(IoCall::Read(keys))) = operation.first() else {
                panic!("the announcement reads its document");
            };
            let mut values = Vec::new();
            for (space, key) in keys {
                values.push(read_value(storage, space, key.to_vec()).await);
            }
            let Ok(Next::Call(IoCall::Write(rows))) = operation.next(IoResult::Values(values))
            else {
                panic!("the announcement writes its rows");
            };
            let queued = (rows.iter()).find(|(space, ..)| *space == SYNC_OUTBOX_KEYSPACE);
            let record: DocumentOutboxRecord = postcard::from_bytes(&queued.unwrap().2).unwrap();
            let DocumentOutboxEvent::Upsert { change, .. } = record.event else {
                panic!("expected revisioned upsert");
            };
            write_entries(storage, rows).await;
            announced.push((bytes, change));
        }
        announced.try_into().unwrap()
    }

    fn interest_target() -> DocumentTarget {
        DocumentTarget::WatchInterest {
            realm_id: RealmId::from_bytes([2u8; 32]),
            node_id: local_node_id(),
        }
    }

    fn digest(path: &str) -> Vec<u8> {
        let mask = WatchEventMask::from_kinds([WatchEventKind::MetadataCreated]);
        let watches = [(path.to_string(), mask)];
        let digest = WatchInterestDigest::from_subscriptions(local_node_id(), watches);
        digest.to_bytes().unwrap()
    }

    /// Applies an event of the announcing node, and answers the digest stored then.
    async fn stored_after(
        storage: &StorageHandle,
        (bytes, change): (Vec<u8>, DocumentChange),
    ) -> Vec<u8> {
        let (target, realm_id) = (interest_target(), RealmId::from_bytes([2u8; 32]));
        let topic_id = target.sync_topic_id(realm_id, &PlacementRef::NIL);
        let peer = irokle::PeerId::from_bytes(*local_node_id().as_bytes());
        let actor_id = irokle::actor_id_for(topic_id, peer);
        let row = (target.storage_keyspace(), target.storage_key().to_vec());
        let plan = ApplyEventPlan {
            topic_id,
            actor_id,
            realm_id,
            identity: SyncQuarantineIdentity {
                topic: topic_id,
                actor: actor_id,
                actor_seq: 1,
                position: 0,
            },
            event: DocumentEvent::Upsert {
                event_id: change.current.event_id,
                target,
                bytes,
                change,
            },
        };
        let context = test_context(storage.clone());
        drive(PlanOperation::new(plan), &context).await.unwrap();
        let stored = read_value(storage, row.0, row.1).await;
        stored.unwrap().to_vec()
    }

    // A peer brings back what the node published before its restore. The node keeps its newer one.
    #[tokio::test]
    async fn own_digest_stays() {
        let storage = MemoryStorage::open();
        let [_, (second, mut change)] = announce_digests(&storage).await;
        change.current.generation = 1_500;
        let kept = stored_after(&storage, (digest("/before/**"), change)).await;
        assert_eq!(kept, second);
    }

    // The newer digest of a node whose clock was set back must not look older to its peers.
    #[tokio::test]
    async fn set_back_accepted() {
        let [first, second] = announce_digests(&MemoryStorage::open()).await;
        assert!(second.1.current.generation > first.1.current.generation);
        let peer = MemoryStorage::open();
        for announced in [first, second] {
            let expected = announced.0.clone();
            assert_eq!(stored_after(&peer, announced).await, expected);
        }
    }

    // The publisher takes an outbox id it knows for done, so the same content announced again under
    // a clock that stands still needs another one.
    #[test]
    fn repeated_digest_advances() {
        let (mut last, mut ids) = (None, Vec::new());
        for path in ["/same/**", "/other/**", "/same/**"] {
            let (target, placement) = (interest_target(), PlacementRef::NIL);
            let mut operation = announce(target, local_node_id(), Vec::new(), placement, false);
            operation.stamp(2_000);
            operation.first().unwrap();
            let read = IoResult::Values(vec![Some(digest(path).into()), last]);
            let Ok(Next::Call(IoCall::Write(rows))) = operation.next(read) else {
                panic!("the announcement writes its rows");
            };
            let row = |space| rows.iter().find(|row| row.0 == space).unwrap().2.clone();
            last = Some(row(SYNC_REVISION_KEYSPACE));
            let record: DocumentOutboxRecord =
                postcard::from_bytes(&row(SYNC_OUTBOX_KEYSPACE)).unwrap();
            ids.push(record.outbox_id);
        }
        assert_ne!(ids[0], ids[2]);
    }

    // A document that changes while it is announced goes out as it is now, never as it was with
    // the newer time of the announcement.
    #[tokio::test]
    async fn announces_newest_bytes() {
        let (realm_id, node_id) = (RealmId::from_bytes([2u8; 32]), local_node_id());
        let document = DocumentTarget::NodeInfo { realm_id, node_id };
        let row = |bytes: &[u8]| {
            let (space, key) = (document.storage_keyspace(), document.storage_key());
            vec![(space, key, Value::from(bytes.to_vec()))]
        };
        for at in 0.. {
            let storage = MemoryStorage::open();
            write_entries(&storage, row(b"old")).await;
            let context = test_context(storage.clone());
            let placement = PlacementRef::NIL;
            let queue = || announce(document.clone(), node_id, Vec::new(), placement, false);
            let announced = drive_retry(queue, &context, b"announce");
            let change = write_entries(&storage, row(b"new"));
            let Some(announced) = run_between(&storage, at, announced, change).await else {
                assert!(at > 0, "an announcement makes storage calls");
                return;
            };
            assert_eq!(announced, Ok(true));
            let queued = scan_prefix(&storage, SYNC_OUTBOX_KEYSPACE, b"").await;
            let record: DocumentOutboxRecord = postcard::from_bytes(&queued[0].1).unwrap();
            let DocumentOutboxEvent::Upsert { bytes, .. } = record.event else {
                panic!("expected revisioned upsert");
            };
            assert_eq!(bytes, b"new", "at call {at}");
        }
    }
}
