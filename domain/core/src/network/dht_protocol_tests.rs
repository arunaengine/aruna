//! Tests the DHT wire codec against arbitrary and edited peer bytes, count bounds and round trips.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use proptest::collection::vec;
use proptest::prelude::*;
use proptest::test_runner::RngSeed;

use super::*;
use crate::testing::{mutated, with_varint};

proptest! {
    #![proptest_config(ProptestConfig {
        cases: 256,
        rng_seed: RngSeed::Fixed(0x0d47_2026),
        failure_persistence: None,
        ..ProptestConfig::default()
    })]

    #[test]
    fn arbitrary_bytes_decode(bytes in peer_bytes()) {
        if let Ok((trace, request)) = decode_traced_request(&bytes) {
            request_stable(&bytes, trace, &request);
        }
        if let Ok(response) = decode_response(&bytes) {
            response_stable(&bytes, &response);
        }
    }

    #[test]
    fn request_round_trips(request in request(), trace in trace()) {
        let bytes = encode_traced_request(&request, trace.clone()).unwrap();
        let (decoded_trace, decoded) = decode_traced_request(&bytes).unwrap();
        prop_assert_eq!(format!("{decoded:?}"), format!("{request:?}"));
        prop_assert_eq!(&decoded_trace, &trace);
        prop_assert_eq!(encode_traced_request(&decoded, decoded_trace).unwrap(), bytes);
    }

    #[test]
    fn response_round_trips(response in response()) {
        let bytes = encode_response(&response).unwrap();
        let decoded = decode_response(&bytes).unwrap();
        prop_assert_eq!(format!("{decoded:?}"), format!("{response:?}"));
        prop_assert_eq!(encode_response(&decoded).unwrap(), bytes);
    }

    #[test]
    fn edited_request_refused(
        request in request(),
        trace in trace(),
        edit in (0u8..3, any::<usize>(), any::<u8>()),
    ) {
        let bytes = encode_traced_request(&request, trace).unwrap();
        let edited = mutated(&bytes, edit.0, edit.1, edit.2);
        // A postcard value delimits itself: a strict prefix or a longer input never decodes.
        if let Ok((trace, decoded)) = decode_traced_request(&edited) {
            prop_assert_eq!(edited.len(), bytes.len(), "length edit decoded");
            request_stable(&edited, trace, &decoded);
        }
    }

    #[test]
    fn edited_response_refused(
        response in response(),
        edit in (0u8..3, any::<usize>(), any::<u8>()),
    ) {
        let bytes = encode_response(&response).unwrap();
        let edited = mutated(&bytes, edit.0, edit.1, edit.2);
        if let Ok(decoded) = decode_response(&edited) {
            prop_assert_eq!(edited.len(), bytes.len(), "length edit decoded");
            response_stable(&edited, &decoded);
        }
    }

    #[test]
    fn node_count_bounds(nodes in vec(node(), 1..=24)) {
        let bytes = encode_response(&DhtResponse::Nodes { nodes: nodes.clone() }).unwrap();
        let count = nodes.len() as u64;
        prop_assert_eq!(&bytes[..2], &[1, count as u8][..]);
        for declared in [0, 1, count - 1, count, count + 1, u64::from(u32::MAX), u64::MAX] {
            let edited = with_varint(&bytes, 1, 1, declared);
            match decode_response(&edited) {
                Ok(decoded) => {
                    prop_assert_eq!(declared, count);
                    prop_assert_eq!(&encode_response(&decoded).unwrap(), &bytes);
                }
                Err(error) => prop_assert!(declared != count, "{error}"),
            }
        }
    }

    #[test]
    fn value_length_bounds(request in put_value()) {
        let mut empty = request.clone();
        let length = match &mut empty {
            DhtRequest::PutValue { value, .. } => std::mem::take(value).len() as u64,
            _ => unreachable!("put_value builds puts"),
        };
        let bytes = encode_request(&request).unwrap();
        let at = encode_request(&empty)
            .unwrap()
            .iter()
            .zip(&bytes)
            .position(|(left, right)| left != right)
            .unwrap();
        let varint = postcard::to_allocvec(&length).unwrap();
        prop_assert_eq!(&bytes[at..at + varint.len()], &varint[..]);
        let rest = (bytes.len() - at - varint.len()) as u64;
        let bounds = [0, 1, length - 1, length, length + 1, rest, rest + 1, u64::MAX];
        for declared in bounds {
            let edited = with_varint(&bytes, at, varint.len(), declared);
            match decode_traced_request(&edited) {
                Ok((trace, decoded)) if declared == length => {
                    prop_assert!(trace.is_none());
                    prop_assert_eq!(&encode_request(&decoded).unwrap(), &bytes);
                }
                Ok((trace, decoded)) => {
                    // The fields after the value need at least one more byte.
                    prop_assert!(declared < rest, "length {declared} decoded");
                    request_stable(&edited, trace, &decoded);
                }
                Err(error) => prop_assert!(declared != length, "{error}"),
            }
        }
    }
}

#[test]
fn forged_claim_decodes() {
    // The codec only carries the publisher claim; `verify_record` is the separate check.
    let publisher = iroh::SecretKey::from_bytes(&[1; 32]);
    let forger = iroh::SecretKey::from_bytes(&[2; 32]);
    let key = DhtKeyId::from_bytes([3; 32]);
    let realm_id = RealmId([4; 32]);
    let value = b"endpoint".to_vec();
    let record = signed_record_bytes(&key, &publisher.public(), &realm_id, &value, 10, 1);
    let request = DhtRequest::PutValue {
        key,
        realm_id,
        value: value.clone(),
        expires_at: 10,
        revision: 1,
        publisher: publisher.public(),
        signature: Some(forger.sign(&record)),
    };

    let decoded = decode_request(&encode_request(&request).unwrap()).unwrap();

    let DhtRequest::PutValue {
        publisher: claimed,
        signature: Some(signature),
        ..
    } = decoded
    else {
        panic!("expected a signed put");
    };
    assert_eq!(claimed, publisher.public());
    assert!(!verify_record(
        &key, &claimed, &realm_id, &value, 10, 1, &signature
    ));
    let genuine = publisher.sign(&record);
    assert!(verify_record(
        &key, &claimed, &realm_id, &value, 10, 1, &genuine
    ));
}

// postcard accepts a varint with padding bytes, so an accepted input may only re-encode shorter.
fn request_stable(bytes: &[u8], trace: Option<DistributedTraceContext>, request: &DhtRequest) {
    let encoded = encode_traced_request(request, trace).unwrap();
    assert!(encoded.len() <= bytes.len(), "{request:?}");
    let (trace, decoded) = decode_traced_request(&encoded).unwrap();
    assert_eq!(encode_traced_request(&decoded, trace).unwrap(), encoded);
}

fn response_stable(bytes: &[u8], response: &DhtResponse) {
    let encoded = encode_response(response).unwrap();
    assert!(encoded.len() <= bytes.len(), "{response:?}");
    let decoded = decode_response(&encoded).unwrap();
    assert_eq!(encode_response(&decoded).unwrap(), encoded);
}

fn peer_bytes() -> impl Strategy<Value = Vec<u8>> {
    // Small leading bytes name real variants, which uniform bytes rarely reach.
    prop_oneof![
        vec(any::<u8>(), 0..512),
        (0u8..2, 0u8..6, vec(any::<u8>(), 0..512)).prop_map(|(trace, variant, rest)| [
            vec![trace, variant],
            rest
        ]
        .concat()),
    ]
}

fn node() -> impl Strategy<Value = NodeId> {
    any::<[u8; 32]>().prop_map(|seed| iroh::SecretKey::from_bytes(&seed).public())
}

fn trace() -> impl Strategy<Value = Option<DistributedTraceContext>> {
    proptest::option::of(
        ("[ -~]{0,64}", proptest::option::of("[ -~]{0,32}"))
            .prop_map(|(parent, state)| DistributedTraceContext::new(parent, state)),
    )
}

fn request() -> impl Strategy<Value = DhtRequest> {
    prop_oneof![
        Just(DhtRequest::Ping),
        any::<[u8; 32]>().prop_map(|target| DhtRequest::FindNode { target }),
        (any::<[u8; 32]>(), proptest::option::of(any::<[u8; 32]>())).prop_map(|(key, realm)| {
            DhtRequest::GetValue {
                key: DhtKeyId::from_bytes(key),
                realm_filter: realm.map(RealmId),
            }
        }),
        put_value(),
    ]
}

fn put_value() -> impl Strategy<Value = DhtRequest> {
    (
        any::<[u8; 32]>(),
        any::<[u8; 32]>(),
        vec(any::<u8>(), 1..300),
        any::<u64>(),
        any::<u64>(),
        any::<bool>(),
    )
        .prop_map(|(seed, realm, value, expires_at, revision, signed)| {
            let secret = iroh::SecretKey::from_bytes(&seed);
            let key = DhtKeyId::from_bytes(*blake3::hash(&seed).as_bytes());
            let realm_id = RealmId(realm);
            let publisher = secret.public();
            let record =
                signed_record_bytes(&key, &publisher, &realm_id, &value, expires_at, revision);
            DhtRequest::PutValue {
                key,
                realm_id,
                value,
                expires_at,
                revision,
                publisher,
                signature: signed.then(|| secret.sign(&record)),
            }
        })
}

fn response() -> impl Strategy<Value = DhtResponse> {
    let codes = vec![
        ErrorCode::InvalidRequest,
        ErrorCode::KeyNotFound,
        ErrorCode::StorageFull,
        ErrorCode::Internal,
        ErrorCode::InvalidSignature,
    ];
    prop_oneof![
        Just(DhtResponse::Pong),
        vec(node(), 0..=24).prop_map(|nodes| DhtResponse::Nodes { nodes }),
        (vec(stored(), 0..3), vec(node(), 0..4)).prop_map(|(entries, closer_nodes)| {
            DhtResponse::Value {
                entries,
                closer_nodes,
            }
        }),
        Just(DhtResponse::Stored),
        (proptest::sample::select(codes), "[ -~]{0,64}")
            .prop_map(|(code, message)| DhtResponse::Error { code, message }),
    ]
}

fn stored() -> impl Strategy<Value = StoredValue> {
    put_value().prop_map(|request| match request {
        DhtRequest::PutValue {
            realm_id,
            value,
            expires_at,
            revision,
            publisher,
            signature,
            ..
        } => StoredValue {
            publisher,
            realm_id,
            value,
            expires_at,
            revision,
            signature: signature.unwrap_or(iroh::Signature::from_bytes(&[0; 64])),
        },
        _ => unreachable!("put_value builds puts"),
    })
}
