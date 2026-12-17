//! Valid shard stream frames, ALPN names, metadata frames and DHT messages that seed the peer
//! fuzz targets, built with the protocol's public encoders.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use aruna_core::alpn::Alpn;
use aruna_core::dht_protocol::{
    DhtRequest, DhtResponse, ErrorCode, encode_request, encode_response,
};
use aruna_core::document::ShardTransportMessage;
use aruna_core::id::DhtKeyId;
use aruna_core::metadata::protocol::{MetadataTransportMessage, encode_frame};
use aruna_core::structs::identity::realm::RealmId;
use aruna_core::structs::placement::record::PlacementRef;
use aruna_p2p::shard_manifest::ShardTransportResponse;

/// The seed corpora of the peer targets, by target name.
pub fn seeds() -> Vec<(&'static str, Vec<Vec<u8>>)> {
    let realm = RealmId::from_bytes([1; 32]);
    let request = ShardTransportMessage::ManifestRequest {
        realm_id: realm,
        placement: PlacementRef::NIL,
    };
    let reject = ShardTransportResponse::Reject("not a holder".to_owned());
    let request = postcard::to_allocvec(&request).expect("a fixed request encodes");
    let reject = postcard::to_allocvec(&reject).expect("a fixed response encodes");
    let shard = [length_prefixed(&request), length_prefixed(&reject)].concat();
    let messages = [
        MetadataTransportMessage::SyncMirrorCreated,
        MetadataTransportMessage::QueryGraphs {
            auth_token: None,
            graph_iris: None,
            sparql: "ASK {}".to_owned(),
        },
    ];
    let metadata: Vec<Vec<u8>> = messages
        .iter()
        .map(|message| encode_frame(message).expect("a fixed message encodes"))
        .collect();
    let key = DhtKeyId::from_bytes([3; 32]);
    let missing = DhtResponse::Error {
        code: ErrorCode::KeyNotFound,
        message: "missing".to_owned(),
    };
    let empty = DhtResponse::Value {
        entries: Vec::new(),
        closer_nodes: Vec::new(),
    };
    let dht = vec![
        dht_input(&DhtRequest::Ping, &DhtResponse::Pong),
        dht_input(
            &DhtRequest::FindNode { target: [4; 32] },
            &DhtResponse::Nodes { nodes: Vec::new() },
        ),
        dht_input(
            &DhtRequest::GetValue {
                key,
                realm_filter: None,
            },
            &empty,
        ),
        dht_input(
            &DhtRequest::GetValue {
                key,
                realm_filter: Some(realm),
            },
            &missing,
        ),
    ];
    vec![
        ("peer_frame", vec![shard, Alpn::Shard.as_bytes().to_vec()]),
        ("peer_metadata", metadata),
        ("peer_dht", dht),
    ]
}

/// `payload` behind its big-endian four-byte length, as a shard stream frames it.
fn length_prefixed(payload: &[u8]) -> Vec<u8> {
    let mut frame = (payload.len() as u32).to_be_bytes().to_vec();
    frame.extend_from_slice(payload);
    frame
}

/// A DHT target input: the request's big-endian two-byte length, the request, the response.
fn dht_input(request: &DhtRequest, response: &DhtResponse) -> Vec<u8> {
    let request = encode_request(request).expect("a fixed request encodes");
    let response = encode_response(response).expect("a fixed response encodes");
    let mut input = (request.len() as u16).to_be_bytes().to_vec();
    input.extend_from_slice(&request);
    input.extend_from_slice(&response);
    input
}
