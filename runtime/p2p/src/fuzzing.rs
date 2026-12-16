//! Entry points of the peer fuzz targets: shard stream frames, ALPN names, metadata transport
//! frames and DHT messages through the DHT state machine. Built only under `cfg(fuzzing)`.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::VecDeque;
use std::fmt::Debug;
use std::sync::Arc;

use aruna_core::alpn::Alpn;
use aruna_core::dht_protocol::{
    DhtRequest, DhtResponse, decode_response, decode_traced_request, encode_response,
    encode_traced_request,
};
use aruna_core::document::ShardTransportMessage;
use aruna_core::effects::DhtCompletion;
use aruna_core::id::DhtKeyId;
use aruna_core::metadata::protocol::{
    MAX_MESSAGE_SIZE, POSTCARD_VARIANT_BYTES, check_header, check_variant, decode_answer,
    decode_frame, encode_frame, variant_read,
};
use aruna_core::trace_context::DistributedTraceContext;
use futures::FutureExt;
use serde::Serialize;
use serde::de::DeserializeOwned;
use tokio::io::AsyncWriteExt;

use crate::dht::constants::ENTRIES_PER_KEY;
use crate::dht::kbucket::K;
use crate::dht::protocol::{DhtCmd, DhtEffect, DhtInput, DhtIo, DhtIoError, DhtIoRequest};
use crate::dht::rpc::validate_response;
use crate::dht::state::DhtStateMachine;
use crate::shard_manifest::{
    MAX_REQUEST_SIZE, MAX_RESPONSE_SIZE, ShardTransportResponse, read_frame,
};
use crate::streams::{BiStream, RecvStream, SendStream, StreamCancellation};

/// Most state machine inputs one run feeds, which bounds lookups that keep finding peers.
const STEP_LIMIT: usize = 512;
/// The clock the state machine starts at, in Unix seconds.
const START_SECS: u64 = 1_700_000_000;

/// Checks an ALPN name and reads shard stream frames with the stream's own reader: one
/// request, then response pages. An accepted frame re-encodes to bytes that decode to the same
/// value.
pub fn frame(bytes: &[u8]) {
    if let Some(alpn) = Alpn::from_bytes(bytes) {
        assert_eq!(alpn.as_bytes(), bytes, "an accepted ALPN is not canonical");
    }
    let Some(mut stream) = sent_stream(bytes) else {
        return;
    };
    let request = read_frame::<ShardTransportMessage>(&mut stream, MAX_REQUEST_SIZE);
    let Some(Ok(request)) = request.now_or_never() else {
        return;
    };
    round_trip(request);
    // Every accepted frame takes its length prefix, so the input bounds the pages.
    loop {
        let page = read_frame::<ShardTransportResponse>(&mut stream, MAX_RESPONSE_SIZE);
        let Some(Ok(page)) = page.now_or_never() else {
            return;
        };
        round_trip(page);
    }
}

/// Reads one metadata frame as the inbound reader does. An accepted message re-encodes to a
/// frame that decodes to an equal message or to one with the same encoding.
pub fn metadata(bytes: &[u8]) {
    let Some((header, rest)) = bytes.split_first_chunk::<5>() else {
        return;
    };
    let class = header[0];
    let length = u32::from_be_bytes([header[1], header[2], header[3], header[4]]) as usize;
    if check_header(class, length, MAX_MESSAGE_SIZE).is_err() {
        return;
    }
    let Some(payload) = rest.get(..length) else {
        return;
    };
    let mut read = 0;
    while read < length.min(POSTCARD_VARIANT_BYTES)
        && (read == 0 || !variant_read(&payload[..read]))
    {
        read += 1;
    }
    if read > 0 && check_variant(&payload[..read], length).is_err() {
        return;
    }
    let _ = decode_answer(payload);
    let Ok(message) = decode_frame(class, payload) else {
        return;
    };
    let frame = encode_frame(&message).expect("an accepted message re-encodes");
    let again = decode_frame(frame[0], &frame[5..]).expect("a re-encoded message decodes");
    // A NaN float is unequal to itself and map order is free, so one of the two must hold.
    assert!(
        again == message || encode_frame(&again).is_ok_and(|bytes| bytes == frame),
        "a metadata message does not round trip"
    );
}

/// Splits the input after a big-endian length into a DHT request and response; each accepted
/// one re-encodes no longer and stays fixed. A state machine serves the request, gets what the
/// RPC reader makes of the response for every RPC it sends, and keeps its answers in bounds.
pub fn dht(bytes: &[u8]) {
    let Some((length, rest)) = bytes.split_first_chunk::<2>() else {
        return;
    };
    let length = usize::from(u16::from_be_bytes(*length)).min(rest.len());
    let (request_bytes, response_bytes) = rest.split_at(length);
    let request = decode_traced_request(request_bytes).ok();
    if let Some((context, request)) = &request {
        check_request(context, request, request_bytes);
    }
    let response = decode_response(response_bytes);
    if let Ok(response) = &response {
        check_response(response, response_bytes);
    }
    // The RPC reader passes on a response only after these checks, and their error otherwise.
    let response = response
        .map_err(DhtIoError::from)
        .and_then(|response| validate_response(&response).map(|()| response));
    serve(request, response);
}

/// The receiving half of an in-process shard stream whose peer sent `bytes` and finished.
fn sent_stream(bytes: &[u8]) -> Option<BiStream> {
    let (mut peer, pipe) = tokio::io::duplex(bytes.len().max(1));
    peer.write_all(bytes).now_or_never()?.ok()?;
    let cancellation = Arc::new(StreamCancellation::default());
    let receiver = RecvStream::Local(Some(pipe), cancellation.clone());
    Some(BiStream(
        SendStream::Local(None, cancellation),
        receiver,
        None,
    ))
}

/// An accepted value re-encodes to bytes that decode to the same value.
fn round_trip<T>(value: T)
where
    T: Serialize + DeserializeOwned + PartialEq + Debug,
{
    let encoded = postcard::to_allocvec(&value).expect("an accepted frame re-encodes");
    let again = postcard::from_bytes::<T>(&encoded).expect("a re-encoded frame decodes");
    assert_eq!(again, value, "a frame does not round trip");
}

fn check_request(context: &Option<DistributedTraceContext>, request: &DhtRequest, input: &[u8]) {
    let encoded =
        encode_traced_request(request, context.clone()).expect("an accepted request re-encodes");
    assert!(encoded.len() <= input.len(), "a re-encoded request grew");
    let (context, again) = decode_traced_request(&encoded).expect("a re-encoded request decodes");
    let twice = encode_traced_request(&again, context).expect("a decoded request re-encodes");
    assert_eq!(twice, encoded, "a request does not round trip");
}

fn check_response(response: &DhtResponse, input: &[u8]) {
    let encoded = encode_response(response).expect("an accepted response re-encodes");
    assert!(encoded.len() <= input.len(), "a re-encoded response grew");
    let again = decode_response(&encoded).expect("a re-encoded response decodes");
    let twice = encode_response(&again).expect("a decoded response re-encodes");
    assert_eq!(twice, encoded, "a response does not round trip");
}

/// Feeds a peer, the request from it and a lookup into a fresh state machine. Storage requests
/// get empty or successful results, and every outbound RPC gets `response` or its error.
fn serve(
    request: Option<(Option<DistributedTraceContext>, DhtRequest)>,
    response: Result<DhtResponse, DhtIoError>,
) {
    let local = iroh::SecretKey::from_bytes(&[1; 32]);
    let peer = iroh::SecretKey::from_bytes(&[2; 32]).public();
    let mut machine = DhtStateMachine::new(local.public(), local, START_SECS);
    let mut inputs = VecDeque::from([DhtInput::Cmd(DhtCmd::AddPeer { node_id: peer })]);
    if let Some((trace_context, request)) = request {
        inputs.push_back(DhtInput::Io(DhtIo::InboundRequest {
            inbound_id: 1,
            peer,
            request,
            trace_context,
        }));
    }
    inputs.push_back(DhtInput::Cmd(DhtCmd::Get {
        op_id: 1,
        key: DhtKeyId::from_bytes([3; 32]),
        realm_filter: None,
        completion: DhtCompletion::Exhaustive,
        trace_context: None,
    }));
    for _ in 0..STEP_LIMIT {
        let Some(input) = inputs.pop_front() else {
            return;
        };
        for effect in machine.step(input) {
            if let DhtEffect::IoRequest(request) = effect
                && let Some(reply) = answer(*request, &response)
            {
                inputs.push_back(reply);
            }
        }
    }
}

/// What the driver feeds back for one IO request. An answer to the inbound request is checked
/// instead, and nothing comes back for it.
fn answer(request: DhtIoRequest, response: &Result<DhtResponse, DhtIoError>) -> Option<DhtInput> {
    let io = match request {
        DhtIoRequest::RpcRequest {
            op_id, phase, peer, ..
        } => match response {
            Ok(response) => DhtIo::RpcResponse {
                op_id,
                phase,
                peer,
                response: response.clone(),
            },
            Err(error) => DhtIo::RpcError {
                op_id,
                phase,
                peer,
                error: error.clone(),
            },
        },
        DhtIoRequest::RpcResponse { response, .. } => {
            check_answer(&response);
            return None;
        }
        DhtIoRequest::DropInbound { .. } => return None,
        DhtIoRequest::StorageRead { op_id, stage, .. } => DhtIo::StorageReadResult {
            op_id,
            stage,
            entries: Vec::new(),
        },
        DhtIoRequest::StorageRevision { op_id, stage } => DhtIo::StorageRevisionResult {
            op_id,
            stage,
            revision: 1,
        },
        DhtIoRequest::StorageMerge { op_id, stage, .. }
        | DhtIoRequest::StoragePrune { op_id, stage, .. } => {
            DhtIo::StorageWriteResult { op_id, stage }
        }
        DhtIoRequest::StorageIter {
            op_id,
            stage,
            index,
            ..
        } => DhtIo::StorageIterResult {
            op_id,
            stage,
            index,
            entries: Vec::new(),
        },
    };
    Some(DhtInput::Io(io))
}

/// An answer the machine sends a peer stays within the bounds a peer enforces and encodes.
fn check_answer(response: &DhtResponse) {
    let bounded = match response {
        DhtResponse::Nodes { nodes } => nodes.len() <= K,
        DhtResponse::Value {
            entries,
            closer_nodes,
        } => entries.len() <= ENTRIES_PER_KEY && closer_nodes.len() <= K,
        DhtResponse::Pong | DhtResponse::Stored | DhtResponse::Error { .. } => true,
    };
    assert!(bounded, "an answer exceeds what a peer accepts");
    let encoded = encode_response(response).expect("an answer encodes");
    decode_response(&encoded).expect("an encoded answer decodes");
}
