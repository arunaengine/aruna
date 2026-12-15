//! Re-exports the DHT wire messages from core, names their kinds and exchanges them over
//! Iroh streams.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

pub use aruna_core::dht_protocol::{
    DHT_ALPN, DhtRequest, DhtResponse, ErrorCode, StoredValue, decode_exact, decode_request,
    decode_response, decode_traced_request, encode_request, encode_response, encode_traced_request,
    signed_record_bytes, verify_record, verify_stored_value,
};

use std::time::{Duration, Instant};

use aruna_core::alpn::Alpn;
use aruna_core::id::NodeId;
use aruna_core::telemetry::{duration_ms, record_duration_ms};
use aruna_core::trace_context::DistributedTraceContext;
use iroh::endpoint::{RecvStream, SendStream};
use tracing::{Span, debug, trace};

use super::constants::{ENTRIES_PER_KEY, MAX_MESSAGE_SIZE, RPC_TIMEOUT};
use super::kbucket::K;
use super::protocol::{DhtIoError, OpId, RpcPhase};
use crate::connection_pool::{ConnectionPool, PoolConnectError};
use crate::telemetry::{record_selected_path, warn_iroh_phase, warn_iroh_request};

pub(super) const fn request_kind(request: &DhtRequest) -> &'static str {
    match request {
        DhtRequest::Ping => "ping",
        DhtRequest::FindNode { .. } => "find_node",
        DhtRequest::GetValue { .. } => "get_value",
        DhtRequest::PutValue { .. } => "put_value",
    }
}

pub(super) const fn response_kind(response: &DhtResponse) -> &'static str {
    match response {
        DhtResponse::Pong => "pong",
        DhtResponse::Nodes { .. } => "nodes",
        DhtResponse::Value { .. } => "value",
        DhtResponse::Stored => "stored",
        DhtResponse::Error { .. } => "error",
    }
}

fn pool_connect_error(error: PoolConnectError) -> DhtIoError {
    match error {
        PoolConnectError::Timeout => DhtIoError::Timeout,
        PoolConnectError::Shutdown => DhtIoError::Shutdown,
        other => DhtIoError::network(other),
    }
}

pub(super) fn encode_request_frame(
    request: &DhtRequest,
    trace_context: Option<DistributedTraceContext>,
) -> Result<Vec<u8>, DhtIoError> {
    let bytes = encode_traced_request(request, trace_context)?;
    if bytes.len() > MAX_MESSAGE_SIZE {
        return Err(DhtIoError::invalid_request("request too large"));
    }
    Ok(bytes)
}

#[tracing::instrument(
    name = "dht.rpc.request.io",
    level = "debug",
    skip(connection_pool, request, trace_context),
    fields(op_id, phase = ?phase, peer = %peer, request = request_kind(&request))
)]
pub(super) async fn rpc_request(
    connection_pool: ConnectionPool,
    op_id: OpId,
    phase: RpcPhase,
    peer: NodeId,
    request: DhtRequest,
    trace_context: Option<DistributedTraceContext>,
) -> Result<DhtResponse, DhtIoError> {
    let span = Span::current();
    let total_started = Instant::now();
    let request_bytes = encode_request_frame(&request, trace_context)?;
    span.record("iroh.request_bytes", request_bytes.len() as u64);

    let connect_started = Instant::now();
    let conn = match connection_pool.get_or_connect(peer, Alpn::Dht).await {
        Ok(conn) => {
            let elapsed = connect_started.elapsed();
            record_duration_ms(&span, "iroh.connect_ms", elapsed);
            warn_iroh_phase("dht.rpc", "connect", elapsed);
            trace!(
                event = "dht.rpc.iroh_phase",
                op_id,
                phase = ?phase,
                peer = %peer,
                iroh_phase = "connect",
                duration_ms = duration_ms(elapsed),
                "Completed Iroh DHT RPC phase"
            );
            conn
        }
        Err(error) => {
            let elapsed = connect_started.elapsed();
            record_duration_ms(&span, "iroh.connect_ms", elapsed);
            debug!(
                event = "dht.rpc.iroh_connect_failed",
                op_id,
                phase = ?phase,
                peer = %peer,
                duration_ms = duration_ms(elapsed),
                error = %error,
                "Iroh DHT RPC connect failed"
            );
            return Err(pool_connect_error(error));
        }
    };

    record_selected_path(&span, &conn);

    let open_started = Instant::now();
    let (mut send, mut recv) = match tokio::time::timeout(RPC_TIMEOUT, conn.open_bi()).await {
        Ok(Ok(streams)) => {
            let elapsed = open_started.elapsed();
            record_duration_ms(&span, "iroh.open_bi_ms", elapsed);
            warn_iroh_phase("dht.rpc", "open_bi", elapsed);
            trace!(
                event = "dht.rpc.iroh_phase",
                op_id,
                phase = ?phase,
                peer = %peer,
                iroh_phase = "open_bi",
                duration_ms = duration_ms(elapsed),
                "Completed Iroh DHT RPC phase"
            );
            streams
        }
        Ok(Err(error)) => {
            let elapsed = open_started.elapsed();
            record_duration_ms(&span, "iroh.open_bi_ms", elapsed);
            debug!(
                event = "dht.rpc.iroh_open_bi_failed",
                op_id,
                phase = ?phase,
                peer = %peer,
                duration_ms = duration_ms(elapsed),
                error = %error,
                "Iroh DHT RPC bidirectional stream open failed"
            );
            return Err(DhtIoError::network(error));
        }
        Err(error) => {
            let elapsed = open_started.elapsed();
            record_duration_ms(&span, "iroh.open_bi_ms", elapsed);
            debug!(
                event = "dht.rpc.iroh_open_bi_timeout",
                op_id,
                phase = ?phase,
                peer = %peer,
                duration_ms = duration_ms(elapsed),
                timeout_ms = duration_ms(RPC_TIMEOUT),
                error = %error,
                "Iroh DHT RPC bidirectional stream open timed out"
            );
            return Err(error.into());
        }
    };

    let len = (request_bytes.len() as u32).to_be_bytes();

    let write_started = Instant::now();
    match tokio::time::timeout(RPC_TIMEOUT, async {
        send.write_all(&len).await.map_err(DhtIoError::network)?;
        send.write_all(&request_bytes)
            .await
            .map_err(DhtIoError::network)?;
        send.finish().map_err(DhtIoError::network)?;
        Ok::<(), DhtIoError>(())
    })
    .await
    {
        Ok(Ok(())) => {}
        Ok(Err(error)) => {
            let elapsed = write_started.elapsed();
            record_duration_ms(&span, "iroh.write_request_ms", elapsed);
            debug!(
                event = "dht.rpc.write_request_failed",
                op_id,
                phase = ?phase,
                peer = %peer,
                duration_ms = duration_ms(elapsed),
                error = %error,
                "Failed to write Iroh DHT RPC request"
            );
            return Err(error);
        }
        Err(error) => {
            let elapsed = write_started.elapsed();
            record_duration_ms(&span, "iroh.write_request_ms", elapsed);
            debug!(
                event = "dht.rpc.write_request_timeout",
                op_id,
                phase = ?phase,
                peer = %peer,
                duration_ms = duration_ms(elapsed),
                timeout_ms = duration_ms(RPC_TIMEOUT),
                error = %error,
                "Timed out writing Iroh DHT RPC request"
            );
            return Err(error.into());
        }
    }
    let elapsed = write_started.elapsed();
    record_duration_ms(&span, "iroh.write_request_ms", elapsed);
    warn_iroh_phase("dht.rpc", "write_request", elapsed);
    trace!(
        event = "dht.rpc.iroh_phase",
        op_id,
        phase = ?phase,
        peer = %peer,
        iroh_phase = "write_request",
        duration_ms = duration_ms(elapsed),
        request_bytes = request_bytes.len(),
        "Completed Iroh DHT RPC phase"
    );

    let mut len_buf = [0u8; 4];
    let wait_response_started = Instant::now();
    match tokio::time::timeout(RPC_TIMEOUT, recv.read_exact(&mut len_buf)).await {
        Ok(Ok(_)) => {
            let elapsed = wait_response_started.elapsed();
            record_duration_ms(&span, "iroh.wait_response_header_ms", elapsed);
            warn_iroh_phase("dht.rpc", "wait_response_header", elapsed);
            trace!(
                event = "dht.rpc.iroh_phase",
                op_id,
                phase = ?phase,
                peer = %peer,
                iroh_phase = "wait_response_header",
                duration_ms = duration_ms(elapsed),
                "Completed Iroh DHT RPC phase"
            );
        }
        Ok(Err(error)) => {
            let elapsed = wait_response_started.elapsed();
            record_duration_ms(&span, "iroh.wait_response_header_ms", elapsed);
            return Err(DhtIoError::network(error));
        }
        Err(error) => {
            let elapsed = wait_response_started.elapsed();
            record_duration_ms(&span, "iroh.wait_response_header_ms", elapsed);
            debug!(
                event = "dht.rpc.iroh_response_timeout",
                op_id,
                phase = ?phase,
                peer = %peer,
                duration_ms = duration_ms(elapsed),
                error = %error,
                "Timed out waiting for Iroh DHT RPC response header"
            );
            return Err(error.into());
        }
    }

    let response_len = u32::from_be_bytes(len_buf) as usize;
    span.record("iroh.response_bytes", response_len as u64);
    if response_len > MAX_MESSAGE_SIZE {
        return Err(DhtIoError::invalid_response("response too large"));
    }

    let mut response_bytes = vec![0u8; response_len];
    let read_body_started = Instant::now();
    match tokio::time::timeout(RPC_TIMEOUT, recv.read_exact(&mut response_bytes)).await {
        Ok(Ok(_)) => {
            let elapsed = read_body_started.elapsed();
            record_duration_ms(&span, "iroh.read_response_body_ms", elapsed);
            warn_iroh_phase("dht.rpc", "read_response_body", elapsed);
            trace!(
                event = "dht.rpc.iroh_phase",
                op_id,
                phase = ?phase,
                peer = %peer,
                iroh_phase = "read_response_body",
                duration_ms = duration_ms(elapsed),
                response_bytes = response_len,
                "Completed Iroh DHT RPC phase"
            );
        }
        Ok(Err(error)) => {
            let elapsed = read_body_started.elapsed();
            record_duration_ms(&span, "iroh.read_response_body_ms", elapsed);
            return Err(DhtIoError::network(error));
        }
        Err(error) => {
            let elapsed = read_body_started.elapsed();
            record_duration_ms(&span, "iroh.read_response_body_ms", elapsed);
            debug!(
                event = "dht.rpc.iroh_response_timeout",
                op_id,
                phase = ?phase,
                peer = %peer,
                duration_ms = duration_ms(elapsed),
                error = %error,
                "Timed out reading Iroh DHT RPC response body"
            );
            return Err(error.into());
        }
    }

    let total_elapsed = total_started.elapsed();
    record_duration_ms(&span, "iroh.total_ms", total_elapsed);
    warn_iroh_request("dht.rpc", total_elapsed);
    trace!(
        event = "dht.rpc.iroh_completed",
        op_id,
        phase = ?phase,
        peer = %peer,
        duration_ms = duration_ms(total_elapsed),
        request_bytes = request_bytes.len(),
        response_bytes = response_len,
        "Completed Iroh DHT RPC"
    );

    let response = decode_response(&response_bytes)?;
    validate_response(&response)?;
    Ok(response)
}

pub(super) fn validate_response(response: &DhtResponse) -> Result<(), DhtIoError> {
    match response {
        DhtResponse::Nodes { nodes } if nodes.len() > K => {
            Err(DhtIoError::invalid_response("too many DHT nodes"))
        }
        DhtResponse::Value {
            entries,
            closer_nodes,
        } if entries.len() > ENTRIES_PER_KEY || closer_nodes.len() > K => {
            Err(DhtIoError::invalid_response("too many DHT values or nodes"))
        }
        _ => Ok(()),
    }
}

pub(super) async fn read_stream_request(
    recv: &mut RecvStream,
) -> Result<(Option<DistributedTraceContext>, DhtRequest), DhtIoError> {
    let mut len_buf = [0u8; 4];
    recv.read_exact(&mut len_buf)
        .await
        .map_err(DhtIoError::network)?;

    let len = u32::from_be_bytes(len_buf) as usize;
    if len > MAX_MESSAGE_SIZE {
        return Err(DhtIoError::invalid_request("request too large"));
    }

    let mut req_bytes = vec![0u8; len];
    recv.read_exact(&mut req_bytes)
        .await
        .map_err(DhtIoError::network)?;

    match recv.read_chunk(1).await {
        Ok(None) => {}
        Ok(Some(_)) => {
            return Err(DhtIoError::invalid_request("request framing mismatch"));
        }
        Err(err) => return Err(DhtIoError::network(err)),
    }

    decode_traced_request(&req_bytes).map_err(DhtIoError::invalid_request)
}

pub(super) async fn write_stream_response(
    send: &mut SendStream,
    response: &DhtResponse,
) -> Result<(), DhtIoError> {
    let response_bytes = encode_response(response)?;

    if response_bytes.len() > MAX_MESSAGE_SIZE {
        return Err(DhtIoError::invalid_response("response too large"));
    }

    let len = (response_bytes.len() as u32).to_be_bytes();
    let started = Instant::now();
    match tokio::time::timeout(RPC_TIMEOUT, async {
        send.write_all(&len).await.map_err(DhtIoError::network)?;
        send.write_all(&response_bytes)
            .await
            .map_err(DhtIoError::network)?;
        send.finish().map_err(DhtIoError::network)?;
        Ok::<(), DhtIoError>(())
    })
    .await
    {
        Ok(Ok(())) => {}
        Ok(Err(error)) => {
            debug!(
                event = "dht.rpc.write_response_failed",
                duration_ms = duration_ms(started.elapsed()),
                error = %error,
                "Failed to write inbound DHT RPC response"
            );
            return Err(error);
        }
        Err(error) => {
            debug!(
                event = "dht.rpc.write_response_timeout",
                duration_ms = duration_ms(started.elapsed()),
                timeout_ms = duration_ms(RPC_TIMEOUT),
                error = %error,
                "Timed out writing inbound DHT RPC response"
            );
            return Err(error.into());
        }
    }

    let _ = tokio::time::timeout(Duration::from_millis(100), send.stopped()).await;

    Ok(())
}

#[cfg(test)]
mod tests {
    use aruna_core::id::{DhtKeyId, NodeId};
    use aruna_core::structs::identity::realm::RealmId;
    use aruna_core::trace_context::DistributedTraceContext;

    use super::*;
    use crate::dht::constants::{ENTRIES_PER_KEY, MAX_MESSAGE_SIZE, MAX_STORED_SIZE};
    use crate::dht::kbucket::K;

    fn make_node(bytes: [u8; 32]) -> NodeId {
        NodeId::from_bytes(&bytes).expect("valid test key")
    }

    #[test]
    fn test_request_roundtrip() {
        let req = DhtRequest::FindNode { target: [42u8; 32] };
        let bytes = encode_request(&req).unwrap();
        let decoded = decode_request(&bytes).unwrap();

        if let DhtRequest::FindNode { target } = decoded {
            assert_eq!(target, [42u8; 32]);
        } else {
            panic!("wrong variant");
        }
    }

    #[test]
    fn test_response_roundtrip() {
        let resp = DhtResponse::Nodes {
            nodes: vec![make_node([1u8; 32])],
        };
        let bytes = encode_response(&resp).unwrap();
        let decoded = decode_response(&bytes).unwrap();

        if let DhtResponse::Nodes { nodes } = decoded {
            assert_eq!(nodes.len(), 1);
            assert_eq!(nodes[0], make_node([1u8; 32]));
        } else {
            panic!("wrong variant");
        }
    }

    #[test]
    fn rejects_request_suffix() {
        let mut bytes = encode_request(&DhtRequest::Ping).expect("encode request");
        bytes.push(0);

        assert!(decode_request(&bytes).is_err());
    }

    #[test]
    fn rejects_response_suffix() {
        let mut bytes = encode_response(&DhtResponse::Pong).expect("encode response");
        bytes.push(0);

        assert!(decode_response(&bytes).is_err());
    }

    #[test]
    fn request_trace_roundtrip() {
        let trace_context = DistributedTraceContext::new(
            "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01".to_string(),
            Some("congo=t61rcWkgMzE".to_string()),
        );
        let req = DhtRequest::Ping;

        let bytes =
            encode_traced_request(&req, Some(trace_context.clone())).expect("encode request");
        let (decoded_trace_context, decoded_request) =
            decode_traced_request(&bytes).expect("decode request");

        assert_eq!(decoded_trace_context, Some(trace_context));
        assert!(matches!(decoded_request, DhtRequest::Ping));
    }

    #[test]
    fn get_filter_roundtrip() {
        let key = DhtKeyId::from_data(b"realm-filtered-get");
        let realm_id = RealmId::from_bytes([9u8; 32]);

        let req = DhtRequest::GetValue {
            key,
            realm_filter: Some(realm_id),
        };
        let bytes = encode_request(&req).expect("encode request");
        let decoded = decode_request(&bytes).expect("decode request");

        match decoded {
            DhtRequest::GetValue {
                key: decoded_key,
                realm_filter,
            } => {
                assert_eq!(decoded_key, key);
                assert_eq!(realm_filter, Some(realm_id));
            }
            other => panic!("wrong variant: {other:?}"),
        }
    }

    #[test]
    fn put_signature_roundtrip() {
        let publisher_secret = iroh::SecretKey::from_bytes(&[3u8; 32]);
        let publisher = publisher_secret.public();

        let key = DhtKeyId::from_data(b"signed-put");
        let realm_id = RealmId::from_bytes([7u8; 32]);
        let value = b"payload".to_vec();
        let expires_at: u64 = 42;
        let revision = 7;

        let signed_data =
            signed_record_bytes(&key, &publisher, &realm_id, &value, expires_at, revision);
        let signature = publisher_secret.sign(&signed_data);

        let req = DhtRequest::PutValue {
            key,
            realm_id,
            value: value.clone(),
            expires_at,
            revision,
            publisher,
            signature: Some(signature),
        };
        let bytes = encode_request(&req).expect("encode request");
        let decoded = decode_request(&bytes).expect("decode request");

        match decoded {
            DhtRequest::PutValue {
                key: decoded_key,
                realm_id: decoded_realm_id,
                value: decoded_value,
                expires_at: decoded_expiry,
                revision: decoded_revision,
                publisher: decoded_publisher,
                signature: Some(decoded_signature),
            } => {
                assert_eq!(decoded_key, key);
                assert_eq!(decoded_realm_id, realm_id);
                assert_eq!(decoded_value, value);
                assert_eq!(decoded_expiry, expires_at);
                assert_eq!(decoded_revision, revision);
                assert_eq!(decoded_publisher, publisher);

                let verify_data = signed_record_bytes(
                    &decoded_key,
                    &decoded_publisher,
                    &decoded_realm_id,
                    &decoded_value,
                    decoded_expiry,
                    decoded_revision,
                );
                assert!(
                    decoded_publisher
                        .verify(&verify_data, &decoded_signature)
                        .is_ok()
                );
            }
            other => panic!("wrong variant: {other:?}"),
        }
    }

    #[test]
    fn response_counts_exact() {
        let peers: Vec<NodeId> = (0..=K as u8)
            .map(|seed| iroh::SecretKey::from_bytes(&[seed; 32]).public())
            .collect();
        let entry = StoredValue {
            publisher: peers[0],
            realm_id: RealmId([1; 32]),
            value: Vec::new(),
            expires_at: 0,
            revision: 0,
            signature: iroh::Signature::from_bytes(&[0; 64]),
        };
        let checked = |entries: usize, nodes: &[NodeId]| {
            validate_response(&DhtResponse::Value {
                entries: vec![entry.clone(); entries],
                closer_nodes: nodes.to_vec(),
            })
            .map_err(|error| error.to_string())
        };
        let too_many = Err("invalid response: too many DHT values or nodes".to_string());

        assert!(
            validate_response(&DhtResponse::Nodes {
                nodes: peers[..K].to_vec()
            })
            .is_ok()
        );
        assert_eq!(
            validate_response(&DhtResponse::Nodes {
                nodes: peers.clone()
            })
            .map_err(|error| error.to_string()),
            Err("invalid response: too many DHT nodes".to_string())
        );
        assert_eq!(checked(ENTRIES_PER_KEY, &peers[..K]), Ok(()));
        assert_eq!(checked(ENTRIES_PER_KEY + 1, &[]), too_many);
        assert_eq!(checked(0, &peers), too_many);
    }

    #[test]
    fn wire_limit_enforced() {
        const { assert!(MAX_STORED_SIZE + K * 32 + 1024 <= MAX_MESSAGE_SIZE) };
    }
}
