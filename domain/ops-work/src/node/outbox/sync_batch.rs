//! Syncs one published outbox sub-batch with its peers and finishes it; the admin origins of a
//! batch that must retry wait for it on every other topic.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::time::Duration;

use aruna_core::calls::{IoCall, IoError, IoResult, Next};
use aruna_core::document::{DocumentNetEvent, DocumentReconcileResult};
use aruna_core::document_apply::ApplyError;
use aruna_core::events::{Event, NetEvent};
use aruna_core::id::NodeId;
use aruna_core::operation::Operation;
use aruna_core::structs::identity::realm::RealmId;
use irokle::TopicId;
use ulid::Ulid;

use crate::node::outbox::finish_batch::{FinishBatchOperation, FinishedBatch};
use aruna_ops_identity::sync::outbox::batches::{DrainSubBatch, DrainSyncOutcome};
use aruna_ops_identity::sync::reconcile::SyncTopicsOperation;

type SyncTurn = Result<Next<FinishedBatch>, IoError>;

/// One sub-batch synced and then finished. The usage refresh of its finish records under
/// `generation`.
#[derive(Debug, PartialEq)]
pub struct SyncBatchOperation {
    serving: (NodeId, RealmId),
    generation: Ulid,
    batch: Option<DrainSubBatch>,
    /// Each record's topic, admin origin and stamped lineage, in the order of the record keys.
    entries: Vec<(TopicId, Option<NodeId>, Option<[u8; 32]>)>,
    /// Whether the sync failed, mostly because a peer is absent. The events are in the oplog then.
    undelivered: bool,
    finishing: bool,
    started_ms: u64,
    now_ms: u64,
}

impl SyncBatchOperation {
    pub fn new(serving: (NodeId, RealmId), generation: Ulid, batch: DrainSubBatch) -> Self {
        Self {
            serving,
            generation,
            entries: (batch.topics.iter().copied())
                .zip(batch.origins.iter().copied())
                .enumerate()
                .map(|(index, (topic, origin))| (topic, origin, batch.stamp(index).lineage))
                .collect(),
            batch: Some(batch),
            undelivered: false,
            finishing: false,
            started_ms: 0,
            now_ms: 0,
        }
    }
}

impl Operation for SyncBatchOperation {
    type Output = FinishedBatch;
    type Error = IoError;

    fn stamp(&mut self, now_ms: u64) {
        self.now_ms = now_ms;
    }

    fn first(&mut self) -> SyncTurn {
        let Some(batch) = self.batch.as_mut() else {
            return Err(IoError::Unfinished);
        };
        let (node_id, realm_id) = self.serving;
        let (topics, peers) = (std::mem::take(&mut batch.topics), batch.peers.clone());
        let sync = SyncTopicsOperation::new(realm_id, topics, peers).queuing_metadata(node_id);
        self.started_ms = self.now_ms;
        Ok(Next::Call(IoCall::child(sync)))
    }

    fn next(&mut self, result: IoResult) -> SyncTurn {
        if self.finishing {
            let mut finished = result.child::<FinishedBatch, IoError>()??;
            // A record in the oplog lets a later record of its topic go out on the lineage the
            // finish verified, as that sync carries it in order; a lost record holds both domains.
            if finished.outcome.retry_needed {
                for (index, &(topic, origin, lineage)) in self.entries.iter().enumerate() {
                    let outcome = &mut finished.outcome;
                    match lineage.filter(|_| !finished.lost.contains(&index)) {
                        Some(lineage) => {
                            // An absent peer holds back its topic, not all that the origin sends.
                            let origin = origin.filter(|_| !self.undelivered);
                            outcome.sync_waits.push((origin, topic, lineage));
                        }
                        None => {
                            outcome.blocked_topics.push(topic);
                            outcome.blocked_origins.extend(origin);
                        }
                    }
                }
            }
            return Ok(Next::Done(finished));
        }
        let Some(batch) = self.batch.take() else {
            return Err(IoError::Unfinished);
        };
        let synced = result.child::<DocumentReconcileResult, ApplyError>()?;
        self.undelivered = synced.is_err();
        let synced = DocumentNetEvent::reconciled(synced);
        let event = Event::Net(NetEvent::DocumentSync(synced));
        let elapsed = self.now_ms.saturating_sub(self.started_ms);
        let outcome = DrainSyncOutcome {
            sync_elapsed: Duration::from_millis(elapsed),
            ..DrainSyncOutcome::default()
        };
        // Each record's topic and stamp, in the order of the record keys.
        let stamps = (0..batch.record_keys.len()).map(|index| batch.stamp(index));
        let topics = self.entries.iter().map(|(topic, ..)| *topic);
        let guards = topics.zip(stamps).collect();
        let finished = (batch.record_keys, batch.targets);
        let finish = FinishBatchOperation::new(
            Some(self.serving),
            self.generation,
            finished,
            event,
            outcome,
        )
        .guarded(guards);
        self.finishing = true;
        Ok(Next::Call(IoCall::child(finish)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use aruna_core::calls::ChildOutcome;

    use aruna_ops_identity::sync::outbox::batches::RowStamp;

    fn batch() -> DrainSubBatch {
        let peer = iroh::SecretKey::from_bytes(&[2; 32]).public();
        DrainSubBatch {
            peers: vec![peer],
            documents: Vec::new(),
            topics: vec![TopicId::hash(b"topic")],
            origins: vec![Some(peer)],
            targets: Vec::new(),
            record_keys: vec![b"record".to_vec()],
            stamps: vec![RowStamp {
                lineage: Some([5; 32]),
                digest: None,
            }],
        }
    }

    // A finished batch that must retry blocks no topic: later records go out on its own while it
    // keeps the lineage the record was stamped with. On other topics its admin origins wait after a
    // failure of this node, and go on if only a peer is absent.
    #[test]
    fn retried_batch_waits() {
        let local = iroh::SecretKey::from_bytes(&[1; 32]).public();
        let origin = iroh::SecretKey::from_bytes(&[2; 32]).public();
        let serving = (local, RealmId::from_bytes([3; 32]));
        let absent = Err(ApplyError::Failed("down".to_string()));
        for (synced, waiting) in [
            (absent, None),
            (Ok(DocumentReconcileResult::default()), Some(origin)),
        ] {
            let mut run = SyncBatchOperation::new(serving, Ulid::from_parts(1, 1), batch());
            assert!(matches!(run.first(), Ok(Next::Call(IoCall::Child(_)))));
            let finish = run.next(IoResult::Child(ChildOutcome::new(synced)));
            assert!(matches!(finish, Ok(Next::Call(IoCall::Child(_)))));
            let mut finished = FinishedBatch::default();
            finished.outcome.retry_needed = true;
            let finished = Ok::<_, IoError>(finished);
            let Ok(Next::Done(done)) = run.next(IoResult::Child(ChildOutcome::new(finished)))
            else {
                panic!("the batch finishes");
            };
            let outcome = done.outcome;
            assert!(outcome.blocked_topics.is_empty() && outcome.blocked_origins.is_empty());
            let wait = (waiting, TopicId::hash(b"topic"), [5; 32]);
            assert_eq!(outcome.sync_waits, vec![wait]);
        }
    }

    // A record without an admin origin leaves a wait on its topic too, so no later writer there
    // overtakes it on another lineage.
    #[test]
    fn plain_record_waits() {
        let local = iroh::SecretKey::from_bytes(&[1; 32]).public();
        let serving = (local, RealmId::from_bytes([3; 32]));
        let mut plain = batch();
        plain.origins = vec![None];
        let mut run = SyncBatchOperation::new(serving, Ulid::from_parts(1, 1), plain);
        run.first().unwrap();
        let failed = Err::<DocumentReconcileResult, _>(ApplyError::Failed("down".to_string()));
        run.next(IoResult::Child(ChildOutcome::new(failed)))
            .unwrap();
        let mut finished = FinishedBatch::default();
        finished.outcome.retry_needed = true;
        let finished = Ok::<_, IoError>(finished);
        let Ok(Next::Done(done)) = run.next(IoResult::Child(ChildOutcome::new(finished))) else {
            panic!("the batch finishes");
        };
        let wait = (None, TopicId::hash(b"topic"), [5; 32]);
        assert_eq!(done.outcome.sync_waits, vec![wait]);
    }

    // A record the finish found off its lineage is no longer in the oplog: it blocks its topic
    // and origin instead of letting a same-topic successor go out.
    #[test]
    fn lost_record_blocks() {
        let local = iroh::SecretKey::from_bytes(&[1; 32]).public();
        let serving = (local, RealmId::from_bytes([3; 32]));
        let mut run = SyncBatchOperation::new(serving, Ulid::from_parts(1, 1), batch());
        run.first().unwrap();
        let synced = Ok::<_, ApplyError>(DocumentReconcileResult::default());
        run.next(IoResult::Child(ChildOutcome::new(synced)))
            .unwrap();
        let mut finished = FinishedBatch::default();
        (finished.outcome.retry_needed, finished.lost) = (true, vec![0]);
        let finished = Ok::<_, IoError>(finished);
        let Ok(Next::Done(done)) = run.next(IoResult::Child(ChildOutcome::new(finished))) else {
            panic!("the batch finishes");
        };
        let peer = iroh::SecretKey::from_bytes(&[2; 32]).public();
        assert_eq!(done.outcome.blocked_topics, vec![TopicId::hash(b"topic")]);
        assert_eq!(done.outcome.blocked_origins, vec![peer]);
        assert!(done.outcome.sync_waits.is_empty());
    }
}
