//! Lets a test node be its own peer over in-process streams, and runs an operation as if it
//! started later.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::sync::Mutex;

use aruna_core::alpn::Alpn;
use aruna_core::calls::{IoCall, IoResult, Next};
use aruna_core::id::NodeId;
use aruna_core::metadata::protocol::{MetadataTransportMessage, encode_frame};
use aruna_core::operation::{HoldScope, Operation, TransactionMode};
use aruna_core::structs::identity::realm::RealmId;
use aruna_p2p::config::NetConfig;
use aruna_p2p::streams::BiStream;
use aruna_p2p::{InboundEventHandler, NetHandle};
use aruna_storage::storage::memory::MemoryStorage;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

/// The net of the node with `secret` in `realm_id`. A stream to the node itself never leaves the
/// process, and the net keeps its rows in a store of its own.
pub(crate) async fn own_net(secret: [u8; 32], realm_id: RealmId) -> NetHandle {
    let config = NetConfig {
        secret_key: Some(iroh::SecretKey::from_bytes(&secret)),
        realm_id,
        ..aruna_runner::testing::local_net()
    };
    NetHandle::new(config, MemoryStorage::open()).await.unwrap()
}

/// Answers every request with one message, or hangs up while it has none.
#[derive(Default)]
pub(crate) struct OnePeer(pub(crate) Mutex<Option<MetadataTransportMessage>>);

#[async_trait::async_trait]
impl InboundEventHandler for OnePeer {
    async fn handle_incoming_stream(&self, _alpn: Alpn, mut stream: BiStream, _peer: NodeId) {
        let answer = self.0.lock().unwrap().clone();
        let mut header = [0u8; 5];
        let (Some(answer), Ok(_)) = (answer, stream.1.read_exact(&mut header).await) else {
            return;
        };
        let length = u32::from_be_bytes(header[1..].try_into().unwrap());
        let mut frame = vec![0u8; length as usize];
        stream.1.read_exact(&mut frame).await.ok();
        stream
            .0
            .write_all(&encode_frame(&answer).unwrap())
            .await
            .ok();
        stream.0.finish().ok();
    }
}

/// Runs an operation whose clock is ahead by these milliseconds, so a retry is due at once.
#[derive(Debug, PartialEq)]
pub(crate) struct Later<O>(pub(crate) O, pub(crate) u64);

impl<O: Operation> Operation for Later<O> {
    type Output = O::Output;
    type Error = O::Error;

    fn first(&mut self) -> Result<Next<O::Output>, O::Error> {
        self.0.first()
    }

    fn next(&mut self, result: IoResult) -> Result<Next<O::Output>, O::Error> {
        self.0.next(result)
    }

    fn transaction(&self) -> TransactionMode {
        self.0.transaction()
    }

    fn abort(&mut self) -> Vec<IoCall> {
        self.0.abort()
    }

    fn rolled_back(&mut self) {
        self.0.rolled_back();
    }

    fn stamp(&mut self, now_ms: u64) {
        self.0.stamp(now_ms + self.1);
    }

    fn seed(&mut self, entropy: u128) {
        self.0.seed(entropy);
    }

    fn hold_scope(&self) -> Option<HoldScope> {
        self.0.hold_scope()
    }
}
