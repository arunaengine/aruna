//! Serves a read of the documents in some shards: this node answers for those it serves and names
//! the others, so the sender asks another holder for them.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use aruna_core::calls::{IoCall, IoError, IoResult, Next};
use aruna_core::id::NodeId;
use aruna_core::metadata::protocol::{
    MetadataTransportMessage as Message, decode_message, encode_message,
};
use aruna_core::operation::Operation;
use aruna_core::placement::cover::ShardSet;

use super::ServeNode;
use super::paths::{config_call, read_config};
use super::reads::{CallerReadOperation, ReadReply};
use aruna_ops_identity::forward::transport::reject;

type ShardTurn = Result<Next<Message>, IoError>;

/// Splits the asked shards by this node's own config, then runs the read for those it serves.
#[derive(Debug, PartialEq)]
pub struct ShardReadOperation {
    peer: NodeId,
    node: ServeNode,
    shards: ShardSet,
    request: Vec<u8>,
    /// The shards left to other holders, once the config was read.
    refused: Option<ShardSet>,
}

impl ShardReadOperation {
    pub fn new(peer: NodeId, node: ServeNode, shards: ShardSet, request: Vec<u8>) -> Self {
        Self {
            peer,
            node,
            shards,
            request,
            refused: None,
        }
    }

    fn answer(refused: ShardSet, answer: &Message) -> ShardTurn {
        Ok(Next::Done(match encode_message(answer) {
            Ok(answer) => Message::ShardsRead { refused, answer },
            Err(error) => reject(error),
        }))
    }
}

impl Operation for ShardReadOperation {
    type Output = Message;
    type Error = IoError;

    fn first(&mut self) -> ShardTurn {
        match self.node.local {
            Some((_, realm_id)) => Ok(Next::Call(config_call(realm_id))),
            None => Ok(Next::Done(reject("no realm is served here"))),
        }
    }

    fn next(&mut self, result: IoResult) -> ShardTurn {
        if let Some(refused) = self.refused.take() {
            let answer = result.child::<Message, IoError>()??;
            return Self::answer(refused, &answer);
        }
        let local = self.node.local.map(|(node, _)| node);
        let (Some(config), Some(local)) = (read_config(result)?, local) else {
            return Ok(Next::Done(reject("the realm config is unavailable")));
        };
        if !config.has_node(self.peer) {
            return Ok(Next::Done(reject("the sender is no node of this realm")));
        }
        let request = decode_message(&std::mem::take(&mut self.request)).ok();
        let read = request.and_then(|request| {
            let reply = ReadReply::of(&request).filter(|reply| reply.by_shard())?;
            Some((request, reply))
        });
        let Some((request, reply)) = read else {
            return Ok(Next::Done(reject("this read does not go by shard")));
        };
        let (served, refused) = std::mem::take(&mut self.shards).split_served(&config, local);
        if served.is_empty() {
            return Self::answer(refused, &reject("this node serves none of the shards"));
        }
        self.refused = Some(refused);
        let read = CallerReadOperation::new(self.peer, self.node.clone(), request, reply);
        Ok(Next::Call(IoCall::child(read.within(served))))
    }
}
