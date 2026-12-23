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

/// The registry record of one document, read from this node or else from a holder of its shard;
/// `None` when it does not exist. The caller's rights are not checked, so whoever answers a user
/// with it must do that. No answer of any holder is a timeout, never a missing document.
#[derive(Debug, PartialEq)]
pub struct FindRecordOperation {
    document_id: Ulid,
    local_node: Option<NodeId>,
    realm_id: Option<RealmId>,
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
            return Ok(Next::Done(None));
        };
        let placement = resolve_metadata_id(config, realm_id, None, self.document_id);
        let elsewhere = placement.is_ok_and(|placement| !serves_shard(config, &placement, node));
        if !elsewhere || !is_sync_eligible(config, node) {
            return Ok(Next::Done(None));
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
            FindStage::Local => match result.child::<Found, StorageReadError>()?? {
                Some(record) => Ok(Next::Done(Some(record))),
                None => self.ask(FindStage::Node, NetEffect::LocalNode),
            },
            FindStage::Node => {
                let Event::Net(NetEvent::LocalNode(Some(node))) = result.event()? else {
                    return Ok(Next::Done(None));
                };
                self.local_node = Some(node);
                self.ask(FindStage::Realm, NetEffect::LocalRealm)
            }
            FindStage::Realm => {
                let Event::Net(NetEvent::LocalRealm(Some(realm_id))) = result.event()? else {
                    return Ok(Next::Done(None));
                };
                self.realm_id = Some(realm_id);
                self.stage = FindStage::Config;
                Ok(Next::Call(IoCall::child(GetConfigOperation::new(realm_id))))
            }
            FindStage::Config => {
                match result.child::<RealmConfigDocument, GetConfigError>()? {
                    Ok(config) => self.configured(&config),
                    // Before a realm has a config, every document is local.
                    Err(GetConfigError::DocumentNotFound) => Ok(Next::Done(None)),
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
    use crate::metadata::timestamp_sweep::state_machine_tests::{document, record_bytes};

    fn child(found: Found) -> IoResult {
        IoResult::Child(ChildOutcome::new(Ok::<_, StorageReadError>(found)))
    }

    fn net(event: NetEvent) -> IoResult {
        IoResult::Event(Box::new(Event::Net(event)))
    }

    // An own row answers at once; without a network this node is the only place to look.
    #[test]
    fn own_row_first() {
        let record: MetadataRegistryRecord =
            postcard::from_bytes(&record_bytes(document(1), 5)).expect("record decodes");
        let mut find = FindRecordOperation::new(record.document_id);
        assert!(matches!(find.first(), Ok(Next::Call(IoCall::Child(_)))));
        assert_eq!(
            find.next(child(Some(record.clone()))),
            Ok(Next::Done(Some(record.clone())))
        );
        let mut alone = FindRecordOperation::new(record.document_id);
        alone.first().unwrap();
        assert!(matches!(
            alone.next(child(None)),
            Ok(Next::Call(IoCall::Effect(_)))
        ));
        assert_eq!(
            alone.next(net(NetEvent::LocalNode(None))),
            Ok(Next::Done(None))
        );
    }
}
