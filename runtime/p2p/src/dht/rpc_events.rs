//! Handles RPC responses, RPC errors and inbound requests in the DHT state machine.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::HashMap;

use aruna_core::id::NodeId;
use smallvec::SmallVec;

use super::{
    BootstrapOp, DhtStateMachine, EvictionPingOp, GetOp, InboundGetOp, InboundPutOp,
    MaintenancePingOp, OpState, PutOp, complete_get, first_usable_match, insert_get_floor,
    insert_get_value, io_error_label, pending_rpc_count, realm_matches_filter, record_peer_error,
    stored_value_bounded, stored_value_entry, stored_value_matches, take_pending_rpc,
};
use crate::dht::constants::{ENTRIES_PER_KEY, MAX_CLOCK_SKEW, MAX_TTL_SECS, MAX_VALUE_SIZE};
use crate::dht::kbucket::K;
use crate::dht::protocol::{
    DhtEffect, DhtIoError, DhtIoRequest, DhtOutput, GetCompletedReason, InboundId, OpId, RpcPhase,
    StorageStage,
};
use crate::dht::rpc::{
    DhtRequest, DhtResponse, ErrorCode, request_kind, response_kind, signed_record_bytes,
};
use crate::dht::storage::{MergeError, StoredEntry, entry_is_fresh, merge_validated};

impl DhtStateMachine {
    #[tracing::instrument(
        name = "dht.state.rpc_response",
        level = "debug",
        skip(self, response, out),
        fields(op_id, phase = ?phase, peer = %peer, response = response_kind(&response))
    )]
    pub(super) fn handle_rpc_response(
        &mut self,
        op_id: OpId,
        phase: RpcPhase,
        peer: NodeId,
        response: DhtResponse,
        out: &mut SmallVec<[DhtEffect; 4]>,
    ) {
        let Some(mut op_state) = self.ops.remove(&op_id) else {
            return;
        };
        if !take_pending_rpc(op_state.pending_mut(), phase, peer) {
            self.ops.insert(op_id, op_state);
            return;
        }

        self.route_rpc_response(op_id, phase, peer, response, op_state, out);
    }

    #[tracing::instrument(
        name = "dht.state.rpc_error",
        level = "debug",
        skip(self, error, out),
        fields(op_id, phase = ?phase, peer = %peer, error = %error)
    )]
    pub(super) fn handle_rpc_error(
        &mut self,
        op_id: OpId,
        phase: RpcPhase,
        peer: NodeId,
        error: DhtIoError,
        out: &mut SmallVec<[DhtEffect; 4]>,
    ) {
        let Some(mut op_state) = self.ops.remove(&op_id) else {
            return;
        };
        if !take_pending_rpc(op_state.pending_mut(), phase, peer) {
            self.ops.insert(op_id, op_state);
            return;
        }

        self.route_rpc_error(op_id, phase, peer, error, op_state, out);
    }

    #[tracing::instrument(
        name = "dht.state.rpc_response_state",
        level = "trace",
        skip(self, response, op_state, out),
        fields(op_id, phase = ?phase, peer = %peer, response = response_kind(&response))
    )]
    fn route_rpc_response(
        &mut self,
        op_id: OpId,
        phase: RpcPhase,
        peer: NodeId,
        response: DhtResponse,
        op_state: OpState,
        out: &mut SmallVec<[DhtEffect; 4]>,
    ) {
        match op_state {
            OpState::Put(op) => self.handle_put_response(op_id, phase, peer, response, op, out),
            OpState::Get(op) => self.handle_get_response(op_id, phase, peer, response, op, out),
            OpState::Bootstrap(op) => {
                self.handle_bootstrap_response(op_id, phase, peer, response, op, out)
            }
            OpState::EvictionPing(op) => {
                self.handle_eviction_response(op_id, phase, response, op, out)
            }
            OpState::MaintenancePing(op) => {
                self.handle_maintenance_response(op_id, phase, peer, response, op, out)
            }
            OpState::InboundGet(op) => {
                self.ops.insert(op_id, OpState::InboundGet(op));
            }
            OpState::InboundPut(op) => {
                self.ops.insert(op_id, OpState::InboundPut(op));
            }
        }
    }

    fn handle_put_response(
        &mut self,
        op_id: OpId,
        phase: RpcPhase,
        peer: NodeId,
        response: DhtResponse,
        mut op: PutOp,
        out: &mut SmallVec<[DhtEffect; 4]>,
    ) {
        match phase {
            RpcPhase::PutLookup => {
                match response {
                    DhtResponse::Nodes { nodes } => {
                        op.frontier.responsive.insert(peer);
                        self.insert_peer(peer, out);
                        op.frontier
                            .add_candidates(nodes, self.local_id, op.key.as_bytes());
                    }
                    DhtResponse::Pong
                    | DhtResponse::Value { .. }
                    | DhtResponse::Stored
                    | DhtResponse::Error { .. } => {}
                }

                self.dispatch_put_lookups(op_id, &mut op, out);
                if self.put_lookup_exhausted(&op) {
                    self.begin_put_store(op_id, &mut op, out);
                }
            }
            RpcPhase::PutStore => {
                if matches!(response, DhtResponse::Stored) {
                    op.store_count = op.store_count.saturating_add(1);
                }
                self.queue_put_stores(op_id, &mut op, out);
            }
            _ => {
                self.ops.insert(op_id, OpState::Put(op));
                return;
            }
        }

        self.maybe_complete_put(op_id, op, out);
    }

    fn handle_get_response(
        &mut self,
        op_id: OpId,
        phase: RpcPhase,
        peer: NodeId,
        response: DhtResponse,
        mut op: GetOp,
        out: &mut SmallVec<[DhtEffect; 4]>,
    ) {
        if phase != RpcPhase::GetLookup {
            self.ops.insert(op_id, OpState::Get(op));
            return;
        }

        match response {
            DhtResponse::Value {
                entries,
                closer_nodes,
            } => {
                let mut valid_response = entries.is_empty();
                for entry in entries {
                    if !stored_value_bounded(&op.key, &entry, self.now_secs)
                        || !realm_matches_filter(op.realm_filter.as_ref(), &entry.realm_id)
                    {
                        record_peer_error(&mut op, peer, "invalid_record");
                        continue;
                    }
                    valid_response = true;
                    let record_key = (entry.publisher, entry.realm_id);
                    let stored = stored_value_entry(entry.clone(), self.now_secs);
                    let existing = op.cache_entries.iter().find(|existing| {
                        existing.publisher == entry.publisher && existing.realm_id == entry.realm_id
                    });
                    if existing.is_none() && op.cache_entries.len() >= ENTRIES_PER_KEY {
                        out.push(DhtEffect::Output(DhtOutput::Failed {
                            op_id,
                            error: DhtIoError::StorageFull,
                        }));
                        return;
                    }
                    if existing.is_some_and(|existing| {
                        existing.revision == entry.revision
                            && !stored_value_matches(&entry, existing)
                    }) {
                        out.push(DhtEffect::Output(DhtOutput::Failed {
                            op_id,
                            error: DhtIoError::invalid_response(
                                "publisher returned conflicting DHT records",
                            ),
                        }));
                        return;
                    }
                    if existing.is_some_and(|existing| entry.revision <= existing.revision) {
                        continue;
                    }
                    let merged = match merge_validated(
                        &op.key,
                        op.cache_entries.clone(),
                        stored.clone(),
                        self.now_secs,
                    ) {
                        Ok(merged) => merged,
                        Err(MergeError::Stale) => continue,
                        Err(MergeError::Capacity) => {
                            out.push(DhtEffect::Output(DhtOutput::Failed {
                                op_id,
                                error: DhtIoError::StorageFull,
                            }));
                            return;
                        }
                        Err(MergeError::Encoding | MergeError::Invalid) => {
                            record_peer_error(&mut op, peer, "invalid_record");
                            continue;
                        }
                    };
                    op.cache_entries = merged;
                    if entry_is_fresh(entry.expires_at, self.now_secs) {
                        let first_usable = first_usable_match(&op, record_key.0, record_key.1);
                        if insert_get_value(&mut op, entry) {
                            op.remote_values.insert(record_key);
                            op.remote_entries.insert(record_key, stored);
                        }
                        if first_usable {
                            op.frontier.responsive.insert(peer);
                            self.insert_peer(peer, out);
                            complete_get(op_id, op, GetCompletedReason::FirstUsable, out);
                            return;
                        }
                    } else if insert_get_floor(&mut op, &entry) {
                        op.remote_entries.insert(record_key, stored);
                    }
                }
                if valid_response {
                    op.successful_responses = op.successful_responses.saturating_add(1);
                    op.frontier.responsive.insert(peer);
                    self.insert_peer(peer, out);
                }
                op.frontier
                    .add_candidates(closer_nodes, self.local_id, op.key.as_bytes());
            }
            DhtResponse::Error { code, .. } => {
                record_peer_error(&mut op, peer, format!("remote_error:{code:?}"));
            }
            DhtResponse::Pong | DhtResponse::Nodes { .. } | DhtResponse::Stored => {
                record_peer_error(&mut op, peer, "unexpected_response");
            }
        }

        self.dispatch_get_requests(op_id, &mut op, out);
        self.maybe_complete_get(op_id, op, out);
    }

    fn handle_bootstrap_response(
        &mut self,
        op_id: OpId,
        phase: RpcPhase,
        peer: NodeId,
        response: DhtResponse,
        mut op: BootstrapOp,
        out: &mut SmallVec<[DhtEffect; 4]>,
    ) {
        if phase != RpcPhase::Bootstrap {
            self.ops.insert(op_id, OpState::Bootstrap(op));
            return;
        }

        if matches!(response, DhtResponse::Pong) {
            self.insert_peer(peer, out);
            op.active_nodes = op.active_nodes.saturating_add(1);
        }

        self.finish_bootstrap(
            op_id,
            op,
            DhtIoError::network("no bootstrap nodes reachable"),
            out,
        );
    }

    fn handle_eviction_response(
        &mut self,
        op_id: OpId,
        phase: RpcPhase,
        response: DhtResponse,
        op: EvictionPingOp,
        out: &mut SmallVec<[DhtEffect; 4]>,
    ) {
        if phase != RpcPhase::EvictionPing {
            self.ops.insert(op_id, OpState::EvictionPing(op));
            return;
        }

        self.eviction_buckets.remove(&op.bucket_idx);
        let peer_alive = matches!(response, DhtResponse::Pong);
        if peer_alive {
            self.insert_peer(op.oldest_node, out);
        } else if self
            .routing_table
            .remove_seen(&op.oldest_node, op.oldest_seen)
            .is_some()
        {
            self.routing_table.insert(op.pending_peer.clone());
        }

        if pending_rpc_count(&op.pending, RpcPhase::EvictionPing) > 0 {
            self.ops.insert(op_id, OpState::EvictionPing(op));
        }
    }

    fn handle_maintenance_response(
        &mut self,
        op_id: OpId,
        phase: RpcPhase,
        peer: NodeId,
        response: DhtResponse,
        op: MaintenancePingOp,
        out: &mut SmallVec<[DhtEffect; 4]>,
    ) {
        if phase != RpcPhase::MaintenancePing {
            self.ops.insert(op_id, OpState::MaintenancePing(op));
            return;
        }

        if matches!(response, DhtResponse::Pong) {
            self.insert_peer(peer, out);
        } else {
            let _ = self.routing_table.remove_seen(&op.peer, op.peer_seen);
        }

        if pending_rpc_count(&op.pending, RpcPhase::MaintenancePing) > 0 {
            self.ops.insert(op_id, OpState::MaintenancePing(op));
        }
    }

    #[tracing::instrument(
        name = "dht.state.rpc_error_state",
        level = "trace",
        skip(self, error, op_state, out),
        fields(op_id, phase = ?phase, error = %error)
    )]
    fn route_rpc_error(
        &mut self,
        op_id: OpId,
        phase: RpcPhase,
        peer: NodeId,
        error: DhtIoError,
        op_state: OpState,
        out: &mut SmallVec<[DhtEffect; 4]>,
    ) {
        match op_state {
            OpState::Put(op) => self.handle_put_error(op_id, phase, error, op, out),
            OpState::Get(op) => self.handle_get_error(op_id, phase, peer, error, op, out),
            OpState::Bootstrap(op) => self.handle_bootstrap_error(op_id, phase, error, op, out),
            OpState::EvictionPing(op) => self.handle_eviction_error(op_id, phase, op),
            OpState::MaintenancePing(op) => self.handle_maintenance_error(op_id, phase, op),
            OpState::InboundGet(op) => {
                self.ops.insert(op_id, OpState::InboundGet(op));
            }
            OpState::InboundPut(op) => {
                self.ops.insert(op_id, OpState::InboundPut(op));
            }
        }
    }

    fn handle_put_error(
        &mut self,
        op_id: OpId,
        phase: RpcPhase,
        _error: DhtIoError,
        mut op: PutOp,
        out: &mut SmallVec<[DhtEffect; 4]>,
    ) {
        match phase {
            RpcPhase::PutLookup => {
                self.dispatch_put_lookups(op_id, &mut op, out);
                if self.put_lookup_exhausted(&op) {
                    self.begin_put_store(op_id, &mut op, out);
                }
            }
            RpcPhase::PutStore => self.queue_put_stores(op_id, &mut op, out),
            _ => {
                self.ops.insert(op_id, OpState::Put(op));
                return;
            }
        }

        self.maybe_complete_put(op_id, op, out);
    }

    fn handle_get_error(
        &mut self,
        op_id: OpId,
        phase: RpcPhase,
        peer: NodeId,
        error: DhtIoError,
        mut op: GetOp,
        out: &mut SmallVec<[DhtEffect; 4]>,
    ) {
        if phase != RpcPhase::GetLookup {
            self.ops.insert(op_id, OpState::Get(op));
            return;
        }

        record_peer_error(&mut op, peer, io_error_label(&error));
        self.dispatch_get_requests(op_id, &mut op, out);
        self.maybe_complete_get(op_id, op, out);
    }

    fn handle_bootstrap_error(
        &mut self,
        op_id: OpId,
        phase: RpcPhase,
        error: DhtIoError,
        op: BootstrapOp,
        out: &mut SmallVec<[DhtEffect; 4]>,
    ) {
        if phase != RpcPhase::Bootstrap {
            self.ops.insert(op_id, OpState::Bootstrap(op));
            return;
        }

        self.finish_bootstrap(op_id, op, error, out);
    }

    fn handle_eviction_error(&mut self, op_id: OpId, phase: RpcPhase, op: EvictionPingOp) {
        if phase != RpcPhase::EvictionPing {
            self.ops.insert(op_id, OpState::EvictionPing(op));
            return;
        }

        self.eviction_buckets.remove(&op.bucket_idx);
        if self
            .routing_table
            .remove_seen(&op.oldest_node, op.oldest_seen)
            .is_some()
        {
            self.routing_table.insert(op.pending_peer.clone());
        }
    }

    fn handle_maintenance_error(&mut self, op_id: OpId, phase: RpcPhase, op: MaintenancePingOp) {
        if phase != RpcPhase::MaintenancePing {
            self.ops.insert(op_id, OpState::MaintenancePing(op));
            return;
        }

        let _ = self.routing_table.remove_seen(&op.peer, op.peer_seen);
    }

    #[tracing::instrument(
        name = "dht.state.inbound_request",
        level = "debug",
        skip(self, request, out),
        fields(inbound_id, request = request_kind(&request))
    )]
    pub(super) fn handle_inbound_request(
        &mut self,
        inbound_id: InboundId,
        peer: NodeId,
        request: DhtRequest,
        out: &mut SmallVec<[DhtEffect; 4]>,
    ) {
        if !matches!(&request, DhtRequest::PutValue { .. }) {
            self.insert_peer(peer, out);
        }
        match request {
            DhtRequest::Ping => {
                out.push(DhtEffect::IoRequest(Box::new(DhtIoRequest::RpcResponse {
                    inbound_id,
                    response: DhtResponse::Pong,
                })));
            }
            DhtRequest::FindNode { target } => {
                let nodes = self
                    .routing_table
                    .closest(&target, K)
                    .into_iter()
                    .map(|peer| peer.node_id)
                    .collect();

                out.push(DhtEffect::IoRequest(Box::new(DhtIoRequest::RpcResponse {
                    inbound_id,
                    response: DhtResponse::Nodes { nodes },
                })));
            }
            DhtRequest::GetValue { key, realm_filter } => {
                let op_id = self.allocate_internal_id();
                let mut op = OpState::InboundGet(InboundGetOp {
                    inbound_id,
                    key,
                    realm_filter,
                    pending: HashMap::new(),
                });
                self.queue_storage_read(
                    op_id,
                    &mut op,
                    StorageStage::InboundGetRead,
                    key,
                    realm_filter,
                    out,
                );
                self.ops.insert(op_id, op);
            }
            DhtRequest::PutValue {
                key,
                realm_id,
                value,
                expires_at,
                revision,
                publisher,
                signature,
            } => {
                // A user device is DHT read-only: it never publishes presence
                // and never stores realm state on anyone's behalf.
                if !self.peer_is_eligible(peer) || !self.peer_is_eligible(publisher) {
                    out.push(DhtEffect::IoRequest(Box::new(DhtIoRequest::RpcResponse {
                        inbound_id,
                        response: DhtResponse::Error {
                            code: ErrorCode::InvalidRequest,
                            message: "Node kind may not store DHT values".to_string(),
                        },
                    })));
                    return;
                }

                let Some(signature) = signature else {
                    out.push(DhtEffect::IoRequest(Box::new(DhtIoRequest::RpcResponse {
                        inbound_id,
                        response: DhtResponse::Error {
                            code: ErrorCode::InvalidSignature,
                            message: "Missing publisher signature".to_string(),
                        },
                    })));
                    return;
                };

                if value.len() > MAX_VALUE_SIZE {
                    out.push(DhtEffect::IoRequest(Box::new(DhtIoRequest::RpcResponse {
                        inbound_id,
                        response: DhtResponse::Error {
                            code: ErrorCode::InvalidRequest,
                            message: "DHT value exceeds the maximum size".to_string(),
                        },
                    })));
                    return;
                }

                if revision == 0
                    || !entry_is_fresh(expires_at, self.now_secs)
                    || expires_at.saturating_sub(self.now_secs)
                        > MAX_TTL_SECS.saturating_add(MAX_CLOCK_SKEW)
                {
                    out.push(DhtEffect::IoRequest(Box::new(DhtIoRequest::RpcResponse {
                        inbound_id,
                        response: DhtResponse::Error {
                            code: ErrorCode::InvalidRequest,
                            message: "DHT expiry is invalid".to_string(),
                        },
                    })));
                    return;
                }

                let signed_data =
                    signed_record_bytes(&key, &publisher, &realm_id, &value, expires_at, revision);

                if publisher.verify(&signed_data, &signature).is_err() {
                    out.push(DhtEffect::IoRequest(Box::new(DhtIoRequest::RpcResponse {
                        inbound_id,
                        response: DhtResponse::Error {
                            code: ErrorCode::InvalidSignature,
                            message: "Invalid publisher signature".to_string(),
                        },
                    })));
                    return;
                }

                self.insert_peer(peer, out);

                let new_entry = StoredEntry {
                    publisher,
                    realm_id,
                    value,
                    expires_at,
                    revision,
                    signature,
                    retain_until: expires_at,
                };

                let op_id = self.allocate_internal_id();
                let mut op = OpState::InboundPut(InboundPutOp {
                    inbound_id,
                    pending: HashMap::new(),
                });
                self.queue_storage_merge(
                    op_id,
                    &mut op,
                    StorageStage::InboundPutMerge,
                    key,
                    vec![new_entry],
                    out,
                );
                self.ops.insert(op_id, op);
            }
        }
    }
}
