//! Syncs document topics with their peers and reconciles what arrived.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use aruna_core::calls::{IoCall, IoError, IoResult, Next};
use aruna_core::document::{
    AppliedStep, DocumentEffect, DocumentNetEvent, DocumentReconcileResult,
};
use aruna_core::document_apply::ApplyError;
use aruna_core::document_apply::reconcile::ReconcileTopicsOperation;
use aruna_core::effects::{Effect, NetEffect};
use aruna_core::events::{Event, NetEvent};
use aruna_core::id::NodeId;
use aruna_core::operation::Operation;
use aruna_core::structs::identity::realm::RealmId;

/// Pulls `topics` from `peers` through net, then runs reconcile passes over them until none of
/// them has events left that a pass can apply.
#[derive(Debug, PartialEq)]
pub struct SyncTopicsOperation {
    realm_id: RealmId,
    effect: Option<DocumentEffect>,
    fetched: Option<DocumentNetEvent>,
    /// The node whose drain runs the follow-ups of what is applied, and its first follow-up.
    followups: Option<(NodeId, AppliedStep)>,
    delivers: bool,
    /// What the passes so far applied, once one runs.
    reconciled: Option<DocumentReconcileResult>,
}

impl SyncTopicsOperation {
    /// Syncs the topics this node holds or can join; an unknown one without a peer is skipped.
    pub fn new(realm_id: RealmId, topics: Vec<irokle::TopicId>, peers: Vec<NodeId>) -> Self {
        Self::with(realm_id, DocumentEffect::SyncDocuments { topics, peers })
    }

    /// Only brings the peers what this node published to the topics; nothing is pulled, so a pass
    /// follows only for a topic whose own events still wait for one.
    pub fn delivering(realm_id: RealmId, topics: Vec<irokle::TopicId>, peers: Vec<NodeId>) -> Self {
        Self::with(realm_id, DocumentEffect::DeliverDocuments { topics, peers })
    }

    /// Syncs one topic and fails when it cannot be fetched.
    pub fn single(realm_id: RealmId, topic: irokle::TopicId, peers: Vec<NodeId>) -> Self {
        Self::with(realm_id, DocumentEffect::SyncDocument { topic, peers })
    }

    /// Reconciles after a fetch that already ended with `fetched` and stores the follow-ups of
    /// what it applies for `node_id`'s drain.
    pub fn after_fetch(realm_id: RealmId, fetched: DocumentNetEvent, node_id: NodeId) -> Self {
        Self {
            realm_id,
            effect: None,
            fetched: Some(fetched),
            followups: Some((node_id, AppliedStep::Usage)),
            delivers: false,
            reconciled: None,
        }
    }

    /// Also stores the metadata follow-up of each apply for `node_id`'s drain in the apply's own
    /// transaction; the caller runs the other follow-ups itself.
    pub fn queuing_metadata(mut self, node_id: NodeId) -> Self {
        self.followups = Some((node_id, AppliedStep::Metadata));
        self
    }

    fn with(realm_id: RealmId, effect: DocumentEffect) -> Self {
        let delivers = matches!(effect, DocumentEffect::DeliverDocuments { .. });
        Self {
            realm_id,
            effect: Some(effect),
            fetched: None,
            followups: None,
            delivers,
            reconciled: None,
        }
    }

    fn pass(&self, topics: Vec<irokle::TopicId>) -> Next<DocumentReconcileResult> {
        let mut pass = ReconcileTopicsOperation::new(self.realm_id, topics);
        if let Some((node_id, from)) = self.followups {
            pass = pass.queuing_followups(node_id, from);
        }
        Next::Call(IoCall::child(pass))
    }

    fn reconcile(
        &mut self,
        fetched: DocumentNetEvent,
    ) -> Result<Next<DocumentReconcileResult>, ApplyError> {
        match fetched {
            DocumentNetEvent::DocumentsSynced { topics } if self.delivers && topics.is_empty() => {
                Ok(Next::Done(DocumentReconcileResult::default()))
            }
            DocumentNetEvent::DocumentsSynced { topics } => {
                self.reconciled = Some(DocumentReconcileResult::default());
                Ok(self.pass(topics))
            }
            DocumentNetEvent::Error { error, .. } => Err(ApplyError::Failed(error)),
            _ => Err(IoError::Unexpected {
                expected: "DocumentNetEvent::DocumentsSynced",
                got: "another document sync event",
            }
            .into()),
        }
    }
}

impl Operation for SyncTopicsOperation {
    type Output = DocumentReconcileResult;
    type Error = ApplyError;

    fn first(&mut self) -> Result<Next<DocumentReconcileResult>, ApplyError> {
        if let Some(fetched) = self.fetched.take() {
            return self.reconcile(fetched);
        }
        let effect = self.effect.take().ok_or(IoError::Unfinished)?;
        let effect = Effect::Net(NetEffect::DocumentSync(effect));
        Ok(Next::Call(IoCall::Effect(Box::new(effect))))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<DocumentReconcileResult>, ApplyError> {
        if let Some(mut reconciled) = self.reconciled.take() {
            match result.child::<DocumentReconcileResult, ApplyError>()? {
                Ok(pass) => reconciled.append(pass),
                // What earlier passes applied is followed up, whatever ended this one.
                Err(error) if reconciled.applied() > 0 => {
                    reconciled.left.clear();
                    reconciled.failed.get_or_insert(error);
                }
                Err(error) => return Err(error),
            }
            let left = std::mem::take(&mut reconciled.left);
            if left.is_empty() {
                return Ok(Next::Done(reconciled));
            }
            self.reconciled = Some(reconciled);
            return Ok(self.pass(left));
        }
        match result.event()? {
            Event::Net(NetEvent::DocumentSync(fetched)) => self.reconcile(fetched),
            Event::Net(NetEvent::Error(error)) => Err(ApplyError::Failed(format!("{error:?}"))),
            other => Err(IoError::Unexpected {
                expected: "DocumentNetEvent::DocumentsSynced",
                got: other.label(),
            }
            .into()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use aruna_core::calls::ChildOutcome;
    use aruna_core::document::DocumentTarget;

    fn realm() -> RealmId {
        RealmId::from_bytes([1; 32])
    }

    fn node() -> NodeId {
        iroh::SecretKey::from_bytes(&[1; 32]).public()
    }

    fn topic() -> irokle::TopicId {
        irokle::TopicId::from_bytes([3; 32])
    }

    fn net(event: DocumentNetEvent) -> IoResult {
        IoResult::Event(Box::new(Event::Net(NetEvent::DocumentSync(event))))
    }

    #[test]
    fn syncs_then_reconciles() {
        let mut operation = SyncTopicsOperation::new(realm(), vec![topic()], Vec::new());
        let effect = Effect::Net(NetEffect::DocumentSync(DocumentEffect::SyncDocuments {
            topics: vec![topic()],
            peers: Vec::new(),
        }));
        assert_eq!(
            operation.first(),
            Ok(Next::Call(IoCall::Effect(Box::new(effect))))
        );
        let synced = net(DocumentNetEvent::DocumentsSynced {
            topics: vec![topic()],
        });
        assert!(matches!(
            operation.next(synced),
            Ok(Next::Call(IoCall::Child(_)))
        ));
        let done = DocumentReconcileResult::default();
        let answer = IoResult::Child(ChildOutcome::new(Ok::<_, ApplyError>(done.clone())));
        assert_eq!(operation.next(answer), Ok(Next::Done(done)));
    }

    fn passed(result: Result<DocumentReconcileResult, ApplyError>) -> IoResult {
        IoResult::Child(ChildOutcome::new(result))
    }

    // A pass that leaves events of a topic is followed by the next one at once, and the caller
    // hears of all that was applied, also when the last pass fails.
    #[test]
    fn left_topics_continue() {
        let target = DocumentTarget::RealmConfig { realm_id: realm() };
        let result = |left: Vec<irokle::TopicId>| DocumentReconcileResult {
            targets: vec![target.clone()],
            left,
            ..DocumentReconcileResult::default()
        };
        for lost in [false, true] {
            let fetched = DocumentNetEvent::DocumentsSynced {
                topics: vec![topic()],
            };
            let mut operation = SyncTopicsOperation::after_fetch(realm(), fetched, node());
            let pass = operation.first();
            let next = operation.next(passed(Ok(result(vec![topic()]))));
            assert_eq!(next, pass, "the rest waits");
            let error = ApplyError::Failed("a lost row".to_string());
            let last = match lost {
                true => Err(error.clone()),
                false => Ok(result(Vec::new())),
            };
            let Ok(Next::Done(done)) = operation.next(passed(last)) else {
                panic!("nothing is left");
            };
            assert_eq!(done.applied(), if lost { 1 } else { 2 });
            assert_eq!(done.failed, lost.then_some(error));
        }
    }

    // A delivery pulls nothing, so a pass follows only where an own event still waits for one.
    #[test]
    fn delivery_skips_pass() {
        for waiting in [Vec::new(), vec![topic()]] {
            let mut operation = SyncTopicsOperation::delivering(realm(), vec![topic()], Vec::new());
            let effect = Effect::Net(NetEffect::DocumentSync(DocumentEffect::DeliverDocuments {
                topics: vec![topic()],
                peers: Vec::new(),
            }));
            let first = operation.first();
            assert_eq!(first, Ok(Next::Call(IoCall::Effect(Box::new(effect)))));
            let done = Next::Done(DocumentReconcileResult::default());
            let expected = match waiting.is_empty() {
                true => done,
                false => {
                    let pass = ReconcileTopicsOperation::new(realm(), waiting.clone());
                    Next::Call(IoCall::child(pass))
                }
            };
            let synced = net(DocumentNetEvent::DocumentsSynced { topics: waiting });
            assert_eq!(operation.next(synced), Ok(expected));
        }
    }

    #[test]
    fn fetched_topics_reconcile() {
        let fetched = DocumentNetEvent::DocumentsSynced {
            topics: vec![topic()],
        };
        let mut operation = SyncTopicsOperation::after_fetch(realm(), fetched, node());
        let reconcile = ReconcileTopicsOperation::new(realm(), vec![topic()]);
        let reconcile = reconcile.queuing_followups(node(), AppliedStep::Usage);
        let expected = Next::Call(IoCall::child(reconcile));
        assert_eq!(operation.first(), Ok(expected));
    }

    #[test]
    fn failed_fetch_fails() {
        let fetched = DocumentNetEvent::Error {
            target: None,
            error: "no peer".to_string(),
        };
        let mut operation = SyncTopicsOperation::after_fetch(realm(), fetched, node());
        let expected = ApplyError::Failed("no peer".to_string());
        assert_eq!(operation.first(), Err(expected));
    }

    #[test]
    fn reports_sync_failure() {
        let mut operation = SyncTopicsOperation::single(realm(), topic(), Vec::new());
        operation.first().unwrap();
        let failed = net(DocumentNetEvent::Error {
            target: None,
            error: "no peer".to_string(),
        });
        assert_eq!(
            operation.next(failed),
            Err(ApplyError::Failed("no peer".to_string()))
        );
    }

    #[test]
    fn refuses_other_results() {
        let mut operation = SyncTopicsOperation::single(realm(), topic(), Vec::new());
        operation.first().unwrap();
        assert!(matches!(
            operation.next(IoResult::Done),
            Err(ApplyError::Failed(_))
        ));
    }
}
