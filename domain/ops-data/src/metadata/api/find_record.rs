//! Finds the registry record of one document by its id: here, or at a holder of its shard.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::time::Duration;

use aruna_core::calls::{ChildOutcome, IoCall, IoResult, Next};
use aruna_core::effects::{Effect, NetEffect};
use aruna_core::errors::{StorageError, StorageReadError};
use aruna_core::events::{Event, NetEvent};
use aruna_core::operation::{Operation, boxed_suboperation};

use super::fanout_types::{MetadataFanoutOperation, MetadataFanoutScope};
use super::node_fanout::{
    FanoutParts, NodeAsk, NodeCalls, NodeFanoutOperation, NodePart, child_part, peer_answer,
    peer_request,
};
use super::{
    MetadataApiError, MetadataReadError, MetadataRegistryRecord, MetadataTransportMessage, NodeId,
    RealmConfigDocument, RealmId, Ulid,
};
use crate::metadata::create_document::resolve_metadata_id;
use crate::metadata::record_reads::DocumentRecordOperation;
use aruna_core::placement::cover::serves_shard;
use aruna_ops_identity::document_repository::{GetConfigError, GetConfigOperation};
use aruna_ops_identity::realm::peer_trust::is_sync_eligible;

type Found = Option<MetadataRegistryRecord>;

type FindTurn = Result<Next<Found>, StorageReadError>;

/// The registry record of one document, read from this node, or from a holder if its shard is
/// elsewhere; `None` when it does not exist. The caller's rights are not checked, so whoever
/// answers a user must do that. No answer of any holder is a timeout, never a missing document.
#[derive(Debug, PartialEq)]
pub struct FindRecordOperation {
    document_id: Ulid,
    local_node: Option<NodeId>,
    realm_id: Option<RealmId>,
    /// The row here, which may be an old one if this node has left the shard.
    found: Found,
    stage: FindStage,
}

#[derive(Debug, PartialEq)]
enum FindStage {
    Local,
    Node,
    Realm,
    Config,
    Holders,
}

impl FindRecordOperation {
    pub fn new(document_id: Ulid) -> Self {
        Self {
            document_id,
            local_node: None,
            realm_id: None,
            found: None,
            stage: FindStage::Local,
        }
    }

    fn ask(&mut self, stage: FindStage, effect: NetEffect) -> FindTurn {
        self.stage = stage;
        Ok(Next::Call(IoCall::Effect(Box::new(Effect::Net(effect)))))
    }

    /// Asks the holders, unless this node serves the shard itself or is a device, which takes no
    /// part in reads that skip the rights of a caller.
    fn configured(&mut self, config: &RealmConfigDocument) -> FindTurn {
        let (Some(node), Some(realm_id)) = (self.local_node, self.realm_id) else {
            return Ok(Next::Done(self.found.take()));
        };
        let placement = resolve_metadata_id(config, realm_id, None, self.document_id);
        let elsewhere = placement.is_ok_and(|placement| !serves_shard(config, &placement, node));
        if !elsewhere || !is_sync_eligible(config, node) {
            return Ok(Next::Done(self.found.take()));
        }
        let scope = MetadataFanoutScope::new(None, None, false).over_document(self.document_id);
        let calls = RecordCalls {
            document_id: self.document_id,
        };
        self.stage = FindStage::Holders;
        let label = MetadataFanoutOperation::Record;
        let fanout = NodeFanoutOperation::new((realm_id, node), scope, label, calls);
        Ok(Next::Call(IoCall::child(fanout)))
    }
}

impl Operation for FindRecordOperation {
    type Output = Found;
    type Error = StorageReadError;

    fn first(&mut self) -> FindTurn {
        let read = DocumentRecordOperation::new(self.document_id);
        Ok(Next::Call(IoCall::child(read)))
    }

    fn next(&mut self, result: IoResult) -> FindTurn {
        match self.stage {
            FindStage::Local => {
                self.found = result.child::<Found, StorageReadError>()??;
                self.ask(FindStage::Node, NetEffect::LocalNode)
            }
            FindStage::Node => {
                let Event::Net(NetEvent::LocalNode(Some(node))) = result.event()? else {
                    return Ok(Next::Done(self.found.take()));
                };
                self.local_node = Some(node);
                self.ask(FindStage::Realm, NetEffect::LocalRealm)
            }
            FindStage::Realm => {
                let Event::Net(NetEvent::LocalRealm(Some(realm_id))) = result.event()? else {
                    return Ok(Next::Done(self.found.take()));
                };
                self.realm_id = Some(realm_id);
                self.stage = FindStage::Config;
                Ok(Next::Call(IoCall::child(GetConfigOperation::new(realm_id))))
            }
            FindStage::Config => {
                match result.child::<RealmConfigDocument, GetConfigError>()? {
                    Ok(config) => self.configured(&config),
                    // Before a realm has a config, every document is local.
                    Err(GetConfigError::DocumentNotFound) => Ok(Next::Done(self.found.take())),
                    Err(_) => Err(StorageReadError::Storage(StorageError::Timeout)),
                }
            }
            FindStage::Holders => {
                let answer = result.child::<FanoutParts<Found>, MetadataApiError>()?;
                let (parts, _) =
                    answer.map_err(|_| StorageReadError::Storage(StorageError::Timeout))?;
                let found = parts.into_iter().find_map(|(_, record)| record);
                Ok(Next::Done(found.filter(|record| {
                    record.document_id == self.document_id && Some(record.realm_id) == self.realm_id
                })))
            }
        }
    }
}

/// How a lookup asks a holder for the record.
#[derive(Debug, PartialEq)]
struct RecordCalls {
    document_id: Ulid,
}

impl NodeCalls for RecordCalls {
    type Part = Found;

    fn local(&self, _ask: &NodeAsk) -> Effect {
        let read = DocumentRecordOperation::new(self.document_id);
        Effect::SubOperation(boxed_suboperation(read, |result| {
            Event::Child(ChildOutcome::new(result))
        }))
    }

    fn remote(&self, ask: &NodeAsk, timeout: Duration) -> Effect {
        let message = MetadataTransportMessage::ReadRecord {
            document_id: self.document_id,
        };
        peer_request(ask, &message, timeout)
    }

    fn read(
        &self,
        node: NodeId,
        local: bool,
        event: Event,
    ) -> Result<NodePart<Found>, MetadataReadError> {
        if local {
            return child_part::<Found, StorageReadError>(event);
        }
        match peer_answer(node, event)? {
            (MetadataTransportMessage::RecordRead { result }, refused) => {
                Ok((result?.map(|record| *record), refused))
            }
            _ => Err(MetadataReadError::Unavailable),
        }
    }
}

#[cfg(test)]
mod call_tests {
    use super::*;
    use crate::tests::metadata::{document, record_bytes};

    fn child(found: Found) -> IoResult {
        IoResult::Child(ChildOutcome::new(Ok::<_, StorageReadError>(found)))
    }

    fn net(event: NetEvent) -> IoResult {
        IoResult::Event(Box::new(Event::Net(event)))
    }

    // Without a network this node is the only place to look.
    #[test]
    fn own_row_alone() {
        let record: MetadataRegistryRecord =
            postcard::from_bytes(&record_bytes(document(1), 5)).expect("record decodes");
        for found in [Some(record.clone()), None] {
            let mut alone = FindRecordOperation::new(record.document_id);
            assert!(matches!(alone.first(), Ok(Next::Call(IoCall::Child(_)))));
            assert!(matches!(
                alone.next(child(found.clone())),
                Ok(Next::Call(IoCall::Effect(_)))
            ));
            let answer = alone.next(net(NetEvent::LocalNode(None)));
            assert_eq!(answer, Ok(Next::Done(found)));
        }
    }

    // A node that has left the shard may still have the row of then, so a holder answers.
    #[test]
    fn left_shard_asks() {
        use aruna_core::structs::identity::realm::RealmNodeKind;
        use aruna_core::structs::placement::record::METADATA_HANDLE;
        use aruna_core::structured_id::{BucketId, MetaResourceId, PlacementHandle, StructuredId};

        let realm = RealmId([1; 32]);
        let node = |seed: u8| iroh::SecretKey::from_bytes(&[seed; 32]).public();
        let mut config = RealmConfigDocument::default_for_realm(realm, Vec::new());
        config.seed_default_placement();
        for seed in 1..=6 {
            config.ensure_node(node(seed), RealmNodeKind::Server);
        }
        for serves in [true, false] {
            let mut ids = (0..).map(|shard| {
                let handle = PlacementHandle::new(METADATA_HANDLE).unwrap();
                let bucket = BucketId::new(shard).unwrap();
                let id = MetaResourceId::from_parts(1, handle, bucket, 7);
                id.unwrap().as_ulid()
            });
            let id = ids.find(|id| {
                let shard = resolve_metadata_id(&config, realm, None, *id).unwrap();
                serves_shard(&config, &shard, node(1)) == serves
            });
            let id = id.expect("a shard here and one of other nodes");
            let record: MetadataRegistryRecord =
                postcard::from_bytes(&record_bytes(id, 5)).expect("record decodes");
            let mut find = FindRecordOperation::new(id);
            find.first().unwrap();
            let config = Ok::<_, GetConfigError>(config.clone());
            let answers = [
                child(Some(record.clone())),
                net(NetEvent::LocalNode(Some(node(1)))),
                net(NetEvent::LocalRealm(Some(realm))),
                IoResult::Child(ChildOutcome::new(config)),
            ];
            let mut turns = answers.into_iter().map(|answer| find.next(answer).unwrap());
            let found = turns.find_map(|turn| match turn {
                Next::Done(found) => Some(found),
                _ => None,
            });
            assert_eq!(found, serves.then_some(Some(record)));
        }
    }
}
