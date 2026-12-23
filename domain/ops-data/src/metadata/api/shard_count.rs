//! Counts the live documents of the realm, or of one group by purpose, over all document shards.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::time::Duration;

use aruna_core::calls::{ChildOutcome, IoCall, IoResult, Next};
use aruna_core::effects::Effect;
use aruna_core::events::Event;
use aruna_core::metadata::MetadataError;
use aruna_core::metadata::api::DocumentCounts;
use aruna_core::operation::{Operation, boxed_suboperation};
use aruna_core::placement::cover::ShardSet;

use super::access::internal;
use super::fanout_types::{MetadataFanoutOperation, MetadataFanoutScope};
use super::node_fanout::{
    FanoutParts, NodeAsk, NodeCalls, NodeFanoutOperation, NodePart, child_part, peer_answer,
    peer_request,
};
use super::{
    GroupId, MetadataApiError, MetadataReadError, MetadataTransportMessage, NodeId, RealmId,
};
use crate::metadata::realm_counts::{RealmCountError, RealmDocumentsOperation};
use crate::metadata::stats::GroupPurposeOperation;

type CountTurn = Result<Next<DocumentCounts>, MetadataApiError>;

/// This node's count of the live documents in `shards`: of the realm, or of one group by purpose.
#[derive(Debug, PartialEq)]
pub struct DocumentCountOperation {
    group_id: Option<GroupId>,
    shards: Option<ShardSet>,
}

impl DocumentCountOperation {
    pub fn new(group_id: Option<GroupId>, shards: Option<ShardSet>) -> Self {
        Self { group_id, shards }
    }
}

impl Operation for DocumentCountOperation {
    type Output = DocumentCounts;
    type Error = MetadataApiError;

    fn first(&mut self) -> CountTurn {
        let shards = self.shards.take();
        Ok(Next::Call(match self.group_id {
            Some(group_id) => IoCall::child(GroupPurposeOperation::new(group_id, shards)),
            None => IoCall::child(RealmDocumentsOperation::new(shards)),
        }))
    }

    fn next(&mut self, result: IoResult) -> CountTurn {
        let counts = match self.group_id {
            Some(_) => result.child::<Option<DocumentCounts>, MetadataApiError>()??,
            None => {
                let documents = result.child::<Option<u64>, RealmCountError>()?;
                let unknown = |error| match error {
                    RealmCountError::Metadata(MetadataError::LocalUnavailable(_)) => {
                        MetadataApiError::ServiceUnavailable
                    }
                    error => internal(error),
                };
                (documents.map_err(unknown)?).map(|documents| DocumentCounts {
                    documents,
                    ..DocumentCounts::default()
                })
            }
        };
        // Without a metadata subsystem this node knows no count, which is not a count of zero.
        counts
            .map(Next::Done)
            .ok_or(MetadataApiError::ServiceUnavailable)
    }
}

/// The count over all document shards, each counted by one holder. It is unavailable when no
/// holder of a shard answered, so it never reads too low.
#[derive(Debug, PartialEq)]
pub struct CountDocumentsOperation {
    realm_id: RealmId,
    /// This node on the network; without one the node counts what it has itself.
    local_node: Option<NodeId>,
    group_id: Option<GroupId>,
}

impl CountDocumentsOperation {
    pub fn new(
        (realm_id, local_node): (RealmId, Option<NodeId>),
        group_id: Option<GroupId>,
    ) -> Self {
        Self {
            realm_id,
            local_node,
            group_id,
        }
    }
}

impl Operation for CountDocumentsOperation {
    type Output = DocumentCounts;
    type Error = MetadataApiError;

    fn first(&mut self) -> CountTurn {
        let Some(local_node) = self.local_node else {
            let count = DocumentCountOperation::new(self.group_id, None);
            return Ok(Next::Call(IoCall::child(count)));
        };
        let scope = MetadataFanoutScope::new(None, None, false).over_shards(self.group_id);
        let node = (self.realm_id, local_node);
        let calls = CountCalls {
            group_id: self.group_id,
        };
        let fanout = NodeFanoutOperation::new(node, scope, MetadataFanoutOperation::Count, calls);
        Ok(Next::Call(IoCall::child(fanout)))
    }

    fn next(&mut self, result: IoResult) -> CountTurn {
        if self.local_node.is_none() {
            return Ok(Next::Done(
                result.child::<DocumentCounts, MetadataApiError>()??,
            ));
        }
        let (parts, _) = result.child::<FanoutParts<DocumentCounts>, MetadataApiError>()??;
        let total = (parts.into_iter()).fold(DocumentCounts::default(), |total, (_, part)| {
            DocumentCounts {
                documents: total.documents + part.documents,
                datasets: total.datasets + part.datasets,
                profiles: total.profiles + part.profiles,
                process_runs: total.process_runs + part.process_runs,
            }
        });
        Ok(Next::Done(total))
    }
}

/// How the count asks each node for its shards.
#[derive(Debug, PartialEq)]
struct CountCalls {
    group_id: Option<GroupId>,
}

impl NodeCalls for CountCalls {
    type Part = DocumentCounts;

    fn local(&self, ask: &NodeAsk) -> Effect {
        let count = DocumentCountOperation::new(self.group_id, ask.shards.clone());
        Effect::SubOperation(boxed_suboperation(count, |result| {
            Event::Child(ChildOutcome::new(result))
        }))
    }

    fn remote(&self, ask: &NodeAsk, timeout: Duration) -> Effect {
        let message = MetadataTransportMessage::CountDocuments {
            group_id: self.group_id,
        };
        peer_request(ask, &message, timeout)
    }

    fn read(
        &self,
        node: NodeId,
        local: bool,
        event: Event,
    ) -> Result<NodePart<DocumentCounts>, MetadataReadError> {
        if local {
            return child_part::<DocumentCounts, MetadataApiError>(event);
        }
        match peer_answer(node, event)? {
            (MetadataTransportMessage::CountedDocuments { result }, refused) => {
                Ok((result?, refused))
            }
            _ => Err(MetadataReadError::Unavailable),
        }
    }
}
