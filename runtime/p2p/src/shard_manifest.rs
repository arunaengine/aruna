//! The shard manifest wire format and its exchange over shard streams: one request, one header.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::future::Future;
use std::time::Duration;

use aruna_core::alpn::{ADMISSION_CLOSE, Alpn};
use aruna_core::document::{ManifestHeader, ShardTransportMessage};
use aruna_core::id::NodeId;
use aruna_core::structs::identity::node_layout::{MigratedValue, PageError, ValuePage};
use aruna_core::structs::identity::realm::RealmId;
use aruna_core::structs::placement::record::PlacementRef;
use aruna_core::structs::placement::transition::DrainLimit;
use irokle::Storage as _;
use serde::Serialize;
use serde::de::DeserializeOwned;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::time::timeout;
use tracing::debug;

use crate::NetHandle;
use crate::error::NetError;
use crate::streams::BiStream;

/// How long one shard manifest exchange may take on the asking side, from the request to the
/// answer, and how long one read or write of the holder may take.
pub const SHARD_IO_TIMEOUT: Duration = Duration::from_secs(10);

/// A manifest request has only fixed-size identifiers and integer fields. This
/// small envelope leaves encoding headroom without permitting a large body to
/// be allocated before peer authorization.
pub const MAX_REQUEST_SIZE: usize = 128;

/// Bytes of refusal text a holder sends at most; a longer reason is cut at a character boundary.
pub const MAX_REASON_BYTES: usize = 256;

/// The largest answer is a refusal at the text limit: a variant byte, a two-byte length and the
/// text. A header answer takes at most 149 bytes.
pub const MAX_RESPONSE_SIZE: usize = 1 + 2 + MAX_REASON_BYTES;

/// The largest answer with a page of a migrated node, which only the asking side reads.
const MAX_PAGE_RESPONSE: usize = 512 * 1024;

/// Co-holder reply: a refusal (foreign realm, untrusted peer, or a shard the
/// responder does not hold), or the header of its manifest.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, serde::Deserialize)]
pub enum ShardTransportResponse {
    Reject(String),
    Manifest(Box<ManifestHeader>),
    /// A page of a migrated node, or nothing if it does not have the value yet.
    MigratedPage(Option<ValuePage>),
}

/// How the network words a connection that the other node closed itself, so that node is running.
const PEER_CLOSED: &str = "closed by peer";

/// What a node that runs answered instead of a page.
fn refusal(reason: String) -> PageError {
    match reason.contains(ADMISSION_CLOSE) {
        true => PageError::NoMember,
        false => PageError::Refused(reason),
    }
}

impl NetHandle {
    /// Fetches the page `index` of `value` from another migrated node of this realm.
    pub async fn fetch_migrated_page(
        &self,
        node_id: NodeId,
        value: MigratedValue,
        index: u32,
    ) -> Result<Option<ValuePage>, PageError> {
        let request = ShardTransportMessage::MigratedPage {
            realm_id: *self.realm_id(),
            value,
            index,
        };
        let frame = encode_frame(&request, MAX_REQUEST_SIZE).map_err(PageError::Refused)?;
        let stream = self.open_stream(node_id, Alpn::Shard).await;
        let mut stream = stream.map_err(|error| {
            let reason = error.to_string();
            let is_closed = reason.contains(ADMISSION_CLOSE) || reason.contains(PEER_CLOSED);
            match is_closed || matches!(error, NetError::LocalUnavailable(_)) {
                true => refusal(reason),
                false => PageError::Silent(reason),
            }
        })?;
        let answer = exchange(&mut stream, &frame, MAX_PAGE_RESPONSE).await;
        // The error of a lost stream leaves out why the other node closed it.
        let closed = stream.close_reason().unwrap_or_default();
        close_shard_stream(&mut stream).await;
        match answer.map_err(|error| refusal(format!("{error} {closed}")))? {
            ShardTransportResponse::MigratedPage(page) => Ok(page),
            ShardTransportResponse::Reject(reason) => Err(PageError::Refused(reason)),
            ShardTransportResponse::Manifest(_) => {
                let reason = "the node answered something else".to_string();
                Err(PageError::Refused(reason))
            }
        }
    }

    /// Fetches the header of a co-holder's manifest for one shard over the shard ALPN. The request
    /// and the answer share [`SHARD_IO_TIMEOUT`]; opening the stream has its own limit. A `Reject`
    /// from the co-holder (foreign realm, untrusted peer, or a shard it does not hold) is an error.
    pub async fn fetch_manifest_header(
        &self,
        node_id: NodeId,
        realm_id: RealmId,
        placement: PlacementRef,
    ) -> Result<ManifestHeader, String> {
        let request = ShardTransportMessage::ManifestRequest {
            realm_id,
            placement,
        };
        let frame = encode_frame(&request, MAX_REQUEST_SIZE)?;
        let mut stream = self
            .open_stream(node_id, Alpn::Shard)
            .await
            .map_err(|error| error.to_string())?;
        let answer = exchange(&mut stream, &frame, MAX_RESPONSE_SIZE).await;
        close_shard_stream(&mut stream).await;
        match answer? {
            ShardTransportResponse::Manifest(header) => Ok(*header),
            ShardTransportResponse::Reject(reason) => Err(reason),
            ShardTransportResponse::MigratedPage(_) => {
                Err("the node answered something else".into())
            }
        }
    }

    /// The shard topic's fingerprint and encoded clock. Irokle returns empty facts for a
    /// genesis-less topic and a zero digest on storage errors, so callers check existence apart.
    pub fn shard_topic_facts(&self, topic: irokle::TopicId) -> ([u8; 32], Vec<u8>) {
        let node = self.document_sync_node();
        let digest = node
            .sync_fingerprint(topic)
            .map(|fingerprint| fingerprint.fingerprint)
            .unwrap_or([0u8; 32]);
        let cursor = node
            .storage()
            .actor_clock(&topic)
            .ok()
            .and_then(|clock| postcard::to_allocvec(&clock).ok())
            .unwrap_or_default();
        (digest, cursor)
    }

    /// See [`own_position`].
    pub fn own_position(&self, topic: irokle::TopicId) -> Result<Option<DrainLimit>, String> {
        own_position(&self.document_sync_node(), topic)
    }

    /// Hashes the topic lineage and the exact operation at every required frontier
    /// position. Later writes can extend the topic, but cannot change this root.
    pub fn shard_frontier_root(
        &self,
        topic: irokle::TopicId,
        frontier: &irokle::ActorClock,
    ) -> Result<[u8; 32], String> {
        frontier_root(self.document_sync_node().storage(), topic, frontier)
    }
}

/// Ends both directions of a shard stream.
pub async fn close_shard_stream(stream: &mut BiStream) {
    let _ = stream.0.finish();
    let _ = stream.1.stop(0u32.into());
}

/// Reads the request that opens an inbound shard stream.
pub async fn read_manifest_request(stream: &mut BiStream) -> Result<ShardTransportMessage, String> {
    let reading = "reading shard manifest request";
    with_deadline(
        SHARD_IO_TIMEOUT,
        reading,
        read_frame(stream, MAX_REQUEST_SIZE),
    )
    .await
}

/// Answers a request with the header of this holder's manifest.
pub async fn write_manifest(stream: &mut BiStream, header: &ManifestHeader) -> Result<(), String> {
    let writing = "writing shard manifest response";
    let response = ShardTransportResponse::Manifest(Box::new(header.clone()));
    let frame = encode_frame(&response, MAX_RESPONSE_SIZE)?;
    debug!(
        strategy = %header.placement.strategy_id,
        shard = header.placement.shard,
        entries = header.entry_count,
        "Served shard manifest header"
    );
    with_deadline(SHARD_IO_TIMEOUT, writing, write_frame(stream, &frame)).await
}

/// Answers a request with a page of this migrated node.
pub async fn write_migrated_page(
    stream: &mut BiStream,
    page: Option<ValuePage>,
) -> Result<(), String> {
    let frame = encode_frame(
        &ShardTransportResponse::MigratedPage(page),
        MAX_PAGE_RESPONSE,
    )?;
    let writing = "writing a page of a migrated node";
    with_deadline(SHARD_IO_TIMEOUT, writing, write_frame(stream, &frame)).await
}

/// Answers a request with a refusal.
pub async fn write_rejection(stream: &mut BiStream, reason: String) -> Result<(), String> {
    let writing = "writing shard manifest response";
    with_deadline(SHARD_IO_TIMEOUT, writing, write_reject(stream, reason)).await
}

/// The first event of `topic` and the last number of each series of `node` in it, or `None` without
/// the topic. Only a sealed topic keeps both answers of one lineage.
pub(crate) fn own_position(
    node: &irokle::Irokle<irokle::DatabaseStorage>,
    topic: irokle::TopicId,
) -> Result<Option<DrainLimit>, String> {
    let failed = |error| format!("failed to read the own position in a shard topic: {error}");
    let Some(state) = node.storage().topic_state(&topic).map_err(failed)? else {
        return Ok(None);
    };
    let clock = node.storage().actor_clock(&topic).map_err(failed)?;
    let mut last = irokle::ActorClock::new();
    for (actor, number) in clock.iter() {
        if actor.belongs_to(topic, node.peer_id()) {
            last.observe(*actor, *number);
        }
    }
    let genesis = state.genesis;
    Ok(Some(DrainLimit { genesis, last }))
}

/// The root [`NetHandle::shard_frontier_root`] answers, read from `storage`; with an empty
/// frontier it is the topic's lineage root.
pub(crate) fn frontier_root(
    storage: &irokle::DatabaseStorage,
    topic: irokle::TopicId,
    frontier: &irokle::ActorClock,
) -> Result<[u8; 32], String> {
    let state = storage
        .topic_state(&topic)
        .map_err(|error| format!("failed to read shard topic state: {error}"))?
        .ok_or_else(|| "shard topic has no genesis".to_string())?;
    let mut hasher = root_hasher(&state.genesis, frontier.iter().count() as u64);
    for (actor_id, actor_seq) in frontier.iter() {
        let op_id = storage
            .actor_index(&topic, actor_id, *actor_seq)
            .map_err(|error| format!("failed to read shard frontier operation: {error}"))?
            .ok_or_else(|| {
                format!(
                    "shard frontier operation missing for actor {actor_id} sequence {actor_seq}"
                )
            })?;
        hasher.update(actor_id.as_bytes());
        hasher.update(&actor_seq.to_be_bytes());
        hasher.update(op_id.as_bytes());
    }
    Ok(*hasher.finalize().as_bytes())
}

/// The lineage root of a topic with `genesis`: the root of its empty frontier.
pub(crate) fn lineage_root(genesis: &irokle::OpId) -> [u8; 32] {
    *root_hasher(genesis, 0).finalize().as_bytes()
}

fn root_hasher(genesis: &irokle::OpId, positions: u64) -> blake3::Hasher {
    let mut hasher = blake3::Hasher::new();
    hasher.update(b"aruna-shard-frontier-root-v1");
    hasher.update(genesis.as_bytes());
    hasher.update(&positions.to_be_bytes());
    hasher
}

/// Sends the request and reads the one frame that answers it, both within [`SHARD_IO_TIMEOUT`].
async fn exchange(
    stream: &mut BiStream,
    request: &[u8],
    max_size: usize,
) -> Result<ShardTransportResponse, String> {
    let exchange = async {
        write_frame(stream, request).await?;
        stream.0.finish().map_err(|error| error.to_string())?;
        read_frame::<ShardTransportResponse>(stream, max_size).await
    };
    with_deadline(
        SHARD_IO_TIMEOUT,
        "reading the answer of a shard holder",
        exchange,
    )
    .await
}

async fn write_reject(stream: &mut BiStream, reason: String) -> Result<(), String> {
    let response = ShardTransportResponse::Reject(bounded_reason(reason));
    let frame = encode_frame(&response, MAX_RESPONSE_SIZE)?;
    write_frame(stream, &frame).await
}

/// Cuts `reason` to at most [`MAX_REASON_BYTES`] at a character boundary.
fn bounded_reason(mut reason: String) -> String {
    let mut end = reason.len().min(MAX_REASON_BYTES);
    while !reason.is_char_boundary(end) {
        end -= 1;
    }
    reason.truncate(end);
    reason
}

/// Encodes one frame body, refusing one above `max_size`.
fn encode_frame<T: Serialize>(message: &T, max_size: usize) -> Result<Vec<u8>, String> {
    let bytes = postcard::to_allocvec(message).map_err(|error| error.to_string())?;
    if bytes.len() > max_size {
        return Err("shard message exceeds maximum size".to_string());
    }
    Ok(bytes)
}

async fn with_deadline<T>(
    duration: Duration,
    operation: &'static str,
    future: impl Future<Output = Result<T, String>>,
) -> Result<T, String> {
    timeout(duration, future)
        .await
        .unwrap_or_else(|_| Err(format!("timed out {operation}")))
}

async fn write_frame(stream: &mut BiStream, bytes: &[u8]) -> Result<(), String> {
    stream
        .0
        .write_all(&(bytes.len() as u32).to_be_bytes())
        .await
        .map_err(|error| error.to_string())?;
    stream
        .0
        .write_all(bytes)
        .await
        .map_err(|error| error.to_string())?;
    stream.0.flush().await.map_err(|error| error.to_string())
}

pub(crate) async fn read_frame<T: DeserializeOwned>(
    stream: &mut BiStream,
    max_size: usize,
) -> Result<T, String> {
    let mut len_buf = [0u8; 4];
    stream
        .1
        .read_exact(&mut len_buf)
        .await
        .map_err(|error| error.to_string())?;
    let len = u32::from_be_bytes(len_buf) as usize;
    if len > max_size {
        return Err("shard frame exceeds maximum size".to_string());
    }
    let mut bytes = vec![0u8; len];
    stream
        .1
        .read_exact(&mut bytes)
        .await
        .map_err(|error| error.to_string())?;
    postcard::from_bytes(&bytes).map_err(|error| error.to_string())
}

#[cfg(test)]
#[path = "shard_manifest_tests.rs"]
mod tests;
