//! Tests the shard manifest frames, the header exchange and the bounds of its answer.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::*;
use crate::config::{DiscoveryMethod, NetConfig, RelayMethod};
use crate::streams::{BiStream, RecvStream, SendStream, StreamCancellation, sent_stream};
use crate::{InboundEventHandler, NetHandle};
use aruna_core::alpn::Alpn;
use aruna_core::id::NodeId;
use aruna_storage::storage::memory::MemoryStorage;
use async_trait::async_trait;
use std::{sync::Arc, time::Duration};
use tokio::io::{AsyncWriteExt, DuplexStream};
use tokio::sync::mpsc;
use ulid::Ulid;

/// Bytes each direction of an in-process test stream buffers.
const PIPE_BYTES: usize = 64 * 1024;

#[derive(Debug)]
struct StreamCapture(mpsc::UnboundedSender<BiStream>);

#[async_trait]
impl InboundEventHandler for StreamCapture {
    async fn handle_incoming_stream(&self, _alpn: Alpn, stream: BiStream, _node_id: NodeId) {
        self.0.send(stream).expect("capture shard stream");
    }
}

fn placement() -> PlacementRef {
    PlacementRef {
        strategy_id: Ulid::from_bytes([9; 16]),
        shard: 7,
    }
}

fn request() -> ShardTransportMessage {
    ShardTransportMessage::ManifestRequest {
        realm_id: RealmId::from_bytes([2; 32]),
        placement: placement(),
    }
}

/// A header with every integer at its longest encoding.
fn widest_header() -> ManifestHeader {
    let mut placement = placement();
    placement.shard = u32::MAX;
    ManifestHeader {
        placement,
        holder: iroh::SecretKey::from_bytes(&[1u8; 32]).public(),
        digest: [7; 32],
        updated_at_ms: u64::MAX,
        entry_count: u64::MAX,
        entry_digest: [8; 32],
    }
}

/// Both ends of an in-process shard stream: the asking node's and the holder's.
fn stream_pair() -> (BiStream, BiStream) {
    let cancellation = Arc::new(StreamCancellation::default());
    let (asker_send, holder_recv) = tokio::io::duplex(PIPE_BYTES);
    let (holder_send, asker_recv) = tokio::io::duplex(PIPE_BYTES);
    let asker = stream_end(asker_send, asker_recv, &cancellation);
    (asker, stream_end(holder_send, holder_recv, &cancellation))
}

fn stream_end(
    send: DuplexStream,
    recv: DuplexStream,
    cancellation: &Arc<StreamCancellation>,
) -> BiStream {
    let send = SendStream::Local(Some(send), cancellation.clone());
    let recv = RecvStream::Local(Some(recv), cancellation.clone());
    BiStream(send, recv, None)
}

#[test]
fn request_round_trips() {
    let mut placement = placement();
    placement.shard = u32::MAX;
    let message = ShardTransportMessage::ManifestRequest {
        realm_id: RealmId::from_bytes([2; 32]),
        placement,
    };
    let bytes = postcard::to_allocvec(&message).unwrap();
    assert!(bytes.len() <= MAX_REQUEST_SIZE);
    assert_eq!(
        postcard::from_bytes::<ShardTransportMessage>(&bytes).unwrap(),
        message
    );
}

// The largest answers fit the response bound: a header takes 149 bytes and a refusal at the
// text limit takes the whole bound.
#[test]
fn response_round_trips() {
    let reject = ShardTransportResponse::Reject("x".repeat(MAX_REASON_BYTES));
    let bytes = postcard::to_allocvec(&reject).unwrap();
    assert_eq!(
        (bytes[0], bytes.len()),
        (0, MAX_RESPONSE_SIZE),
        "reject variant or size changed"
    );
    assert_eq!(
        postcard::from_bytes::<ShardTransportResponse>(&bytes).unwrap(),
        reject
    );

    let header = ShardTransportResponse::Manifest(Box::new(widest_header()));
    let bytes = postcard::to_allocvec(&header).unwrap();
    assert_eq!(
        (bytes[0], bytes.len()),
        (1, 149),
        "header variant or size changed"
    );
    assert_eq!(
        postcard::from_bytes::<ShardTransportResponse>(&bytes).unwrap(),
        header
    );
}

// The holder reads the request and answers with its header; the asking node reads that header.
#[tokio::test(start_paused = true)]
async fn header_exchange_answers() {
    let (mut asker, mut holder) = stream_pair();
    let frame = encode_frame(&request(), MAX_REQUEST_SIZE).expect("encode request");
    let header = widest_header();
    let serve = async {
        let asked = read_manifest_request(&mut holder).await;
        (asked, write_manifest(&mut holder, &header).await)
    };
    let fetch = exchange(&mut asker, &frame, MAX_RESPONSE_SIZE);
    let (served, fetched) = tokio::join!(serve, fetch);
    assert_eq!(served, (Ok(request()), Ok(())));
    let expected = ShardTransportResponse::Manifest(Box::new(header));
    assert_eq!(fetched, Ok(expected));
}

// A migrated node answers with whole pages, or with nothing while it does not have the value.
#[tokio::test(start_paused = true)]
async fn migrated_pages_arrive() {
    let asked = ShardTransportMessage::MigratedPage {
        realm_id: RealmId::from_bytes([7; 32]),
        value: MigratedValue::Decision,
        index: u32::MAX,
    };
    let frame = encode_frame(&asked, MAX_REQUEST_SIZE).expect("the request fits");
    let pages = MigratedValue::Part.pages(&vec![5; 300 * 1024]);
    let age_ms = 7;
    let pages = pages.into_iter();
    let pages = pages.map(|(_, bytes)| Some(ValuePage { bytes, age_ms }));
    for page in pages.chain([None]) {
        let (mut asker, mut holder) = stream_pair();
        let serve = async {
            let read = read_manifest_request(&mut holder).await;
            (read, write_migrated_page(&mut holder, page.clone()).await)
        };
        let fetch = exchange(&mut asker, &frame, MAX_PAGE_RESPONSE);
        let (served, fetched) = tokio::join!(serve, fetch);
        assert_eq!(served, (Ok(asked.clone()), Ok(())));
        assert_eq!(fetched, Ok(ShardTransportResponse::MigratedPage(page)));
    }
}

// A long refusal is cut at a character boundary, so its frame stays within the bound.
#[tokio::test(start_paused = true)]
async fn rejection_text_bounded() {
    let (mut asker, mut holder) = stream_pair();
    let reason = "\u{20ac}".repeat(100);
    let refused = write_rejection(&mut holder, reason.clone()).await;
    assert_eq!(refused, Ok(()));
    let read = read_frame::<ShardTransportResponse>(&mut asker, MAX_RESPONSE_SIZE).await;
    let Ok(ShardTransportResponse::Reject(sent)) = read else {
        panic!("expected a refusal within the bound");
    };
    assert_eq!(sent.len(), MAX_REASON_BYTES - 1);
    assert!(reason.starts_with(&sent));
}

// The asking node refuses an answer longer than the bound from its length alone, before it
// reads or allocates the body.
#[tokio::test(start_paused = true)]
async fn oversized_answer_refused() {
    let (mut asker, mut holder) = stream_pair();
    let oversized = u32::try_from(MAX_RESPONSE_SIZE + 1).unwrap();
    holder.0.write_all(&oversized.to_be_bytes()).await.unwrap();
    let frame = encode_frame(&request(), MAX_REQUEST_SIZE).expect("encode request");
    let answer = exchange(&mut asker, &frame, MAX_RESPONSE_SIZE).await;
    assert_eq!(answer, Err("shard frame exceeds maximum size".to_string()));
}

// A holder that never answers fails the exchange at its one deadline.
#[tokio::test(start_paused = true)]
async fn silent_holder_fails() {
    let (mut asker, _holder) = stream_pair();
    let frame = encode_frame(&request(), MAX_REQUEST_SIZE).expect("encode request");
    let answer = exchange(&mut asker, &frame, MAX_RESPONSE_SIZE).await;
    let timed_out = "timed out reading the answer of a shard holder".to_string();
    assert_eq!(answer, Err(timed_out));
}

#[tokio::test]
async fn oversized_request_rejected() {
    let storage_a = MemoryStorage::open();
    let storage_b = MemoryStorage::open();
    let config = || NetConfig {
        bind_addr: "127.0.0.1:0".parse().expect("bind address"),
        discovery_method: DiscoveryMethod::None,
        relay_method: RelayMethod::None,
        ..NetConfig::default()
    };
    let client = NetHandle::new(config(), storage_a)
        .await
        .expect("client net handle");
    let server = NetHandle::new(config(), storage_b)
        .await
        .expect("server net handle");
    client.add_peer_addr(server.endpoint_addr()).await;
    server.add_peer_addr(client.endpoint_addr()).await;
    let (stream_tx, mut stream_rx) = mpsc::unbounded_channel();
    server.set_inbound_handler(Arc::new(StreamCapture(stream_tx)));

    let mut outbound = client
        .open_stream(server.node_id(), Alpn::Shard)
        .await
        .expect("open shard stream");
    outbound
        .0
        .write_all(&1024u32.to_be_bytes())
        .await
        .expect("write oversized request header");
    outbound.0.flush().await.expect("flush request header");
    let mut inbound = tokio::time::timeout(Duration::from_secs(5), stream_rx.recv())
        .await
        .expect("receive shard stream promptly")
        .expect("capture remains open");

    let error = tokio::time::timeout(
        Duration::from_millis(250),
        read_frame::<ShardTransportMessage>(&mut inbound, MAX_REQUEST_SIZE),
    )
    .await
    .expect("oversized header must be rejected without reading its body")
    .expect_err("oversized request must be rejected");
    assert_eq!(error, "shard frame exceeds maximum size");

    client.shutdown().await;
    server.shutdown().await;
}

#[tokio::test]
async fn request_limit_exact() {
    let limit = MAX_REQUEST_SIZE as u32;
    let mut over = sent_stream(&(limit + 1).to_be_bytes()).await;
    assert_eq!(
        read_frame::<ShardTransportMessage>(&mut over, MAX_REQUEST_SIZE).await,
        Err("shard frame exceeds maximum size".to_string())
    );
    // A body of the full size is read; its unknown variant then fails to decode.
    let body = [0xffu8; MAX_REQUEST_SIZE];
    let mut at = sent_stream(&[&limit.to_be_bytes()[..], &body[..]].concat()).await;
    let error = read_frame::<ShardTransportMessage>(&mut at, MAX_REQUEST_SIZE)
        .await
        .unwrap_err();
    assert_ne!(error, "shard frame exceeds maximum size");
}

#[tokio::test]
async fn timeout_reports_operation() {
    let error = with_deadline(
        Duration::from_millis(1),
        "reading shard manifest request",
        std::future::pending::<Result<(), String>>(),
    )
    .await
    .expect_err("pending shard IO must time out");

    assert_eq!(error, "timed out reading shard manifest request");
}
