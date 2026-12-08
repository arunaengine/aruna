//! Handles storage results and storage errors in the DHT state machine.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::{
    DhtStateMachine, OpState, complete_get, first_usable_match, insert_get_floor, insert_get_value,
    realm_matches_filter, storage_error_response, stored_entry_value, stored_value_bounded,
    take_pending_storage,
};
use crate::dht::constants::LOOKUP_MAX_QUERIES;
use crate::dht::kbucket::K;
use crate::dht::protocol::{
    CLEANUP_OP_ID, DhtEffect, DhtIoError, DhtIoRequest, DhtOutput, GetCompletedReason, OpId,
    StorageStage,
};
use crate::dht::rpc::{DhtResponse, StoredValue, signed_record_bytes};
use crate::dht::storage::{
    DeadlineEntry, DeadlineIndex, StoredEntry, entry_is_fresh, retained_entries,
};
use smallvec::SmallVec;

impl DhtStateMachine {
    pub(super) fn handle_storage_revision(
        &mut self,
        op_id: OpId,
        stage: StorageStage,
        revision: u64,
        out: &mut SmallVec<[DhtEffect; 4]>,
    ) {
        let Some(mut op_state) = self.ops.remove(&op_id) else {
            return;
        };
        if stage != StorageStage::PutRevision
            || !take_pending_storage(op_state.pending_mut(), stage)
        {
            self.ops.insert(op_id, op_state);
            return;
        }
        if revision == 0 {
            out.push(DhtEffect::Output(DhtOutput::Failed {
                op_id,
                error: DhtIoError::storage("DHT revision must be non-zero"),
            }));
            return;
        }

        let OpState::Put(mut op) = op_state else {
            self.ops.insert(op_id, op_state);
            return;
        };
        let signed_data = signed_record_bytes(
            &op.key,
            &self.local_id,
            &op.realm_id,
            &op.value,
            op.expires_at,
            revision,
        );
        let signature = self.secret_key.sign(&signed_data);
        let entry = StoredEntry {
            publisher: self.local_id,
            realm_id: op.realm_id,
            value: op.value.clone(),
            expires_at: op.expires_at,
            revision,
            signature,
            retain_until: op.expires_at,
        };
        op.revision = Some(revision);
        op.signature = Some(signature);
        let key = op.key;
        let mut op_state = OpState::Put(op);
        self.queue_storage_merge(
            op_id,
            &mut op_state,
            StorageStage::PutLocalMerge,
            key,
            vec![entry],
            out,
        );
        self.ops.insert(op_id, op_state);
    }

    #[tracing::instrument(
        name = "dht.state.storage_read",
        level = "debug",
        skip(self, entries, out),
        fields(op_id, stage = ?stage, entry_count = entries.len())
    )]
    pub(super) fn handle_storage_read(
        &mut self,
        op_id: OpId,
        stage: StorageStage,
        entries: Vec<StoredEntry>,
        out: &mut SmallVec<[DhtEffect; 4]>,
    ) {
        if op_id == CLEANUP_OP_ID {
            return;
        }

        let Some(mut op_state) = self.ops.remove(&op_id) else {
            return;
        };
        if !take_pending_storage(op_state.pending_mut(), stage) {
            self.ops.insert(op_id, op_state);
            return;
        }

        match op_state {
            OpState::Put(op) => {
                self.ops.insert(op_id, OpState::Put(op));
            }
            OpState::Get(mut op) => {
                if stage != StorageStage::GetLocalRead {
                    self.ops.insert(op_id, OpState::Get(op));
                    return;
                }

                let entries = retained_entries(entries, self.now_secs);
                op.cache_entries = entries.clone();
                for entry in entries {
                    if !realm_matches_filter(op.realm_filter.as_ref(), &entry.realm_id) {
                        continue;
                    }
                    let value = stored_entry_value(entry);
                    if !stored_value_bounded(&op.key, &value, self.now_secs) {
                        continue;
                    }
                    if entry_is_fresh(value.expires_at, self.now_secs) {
                        let first_usable = first_usable_match(&op, value.publisher, value.realm_id);
                        insert_get_value(&mut op, value);
                        if first_usable {
                            complete_get(op_id, op, GetCompletedReason::FirstUsable, out);
                            return;
                        }
                    } else {
                        insert_get_floor(&mut op, &value);
                    }
                }

                op.frontier.add_candidates(
                    self.routing_table
                        .closest(op.key.as_bytes(), LOOKUP_MAX_QUERIES)
                        .into_iter()
                        .map(|peer| peer.node_id),
                    self.local_id,
                    op.key.as_bytes(),
                );

                self.dispatch_get_requests(op_id, &mut op, out);
                self.maybe_complete_get(op_id, op, out);
            }
            OpState::InboundGet(op) => {
                if stage != StorageStage::InboundGetRead {
                    self.ops.insert(op_id, OpState::InboundGet(op));
                    return;
                }

                let now = self.now_secs;
                let values: Vec<StoredValue> = retained_entries(entries, now)
                    .into_iter()
                    .map(stored_entry_value)
                    .filter(|entry| {
                        realm_matches_filter(op.realm_filter.as_ref(), &entry.realm_id)
                            && stored_value_bounded(&op.key, entry, now)
                    })
                    .collect();
                let closer_nodes = self
                    .routing_table
                    .closest(op.key.as_bytes(), K)
                    .into_iter()
                    .map(|peer| peer.node_id)
                    .collect();

                out.push(DhtEffect::IoRequest(Box::new(DhtIoRequest::RpcResponse {
                    inbound_id: op.inbound_id,
                    response: DhtResponse::Value {
                        entries: values,
                        closer_nodes,
                    },
                })));
            }
            OpState::InboundPut(op) => {
                self.ops.insert(op_id, OpState::InboundPut(op));
            }
            OpState::Bootstrap(op) => {
                self.ops.insert(op_id, OpState::Bootstrap(op));
            }
            OpState::EvictionPing(op) => {
                self.ops.insert(op_id, OpState::EvictionPing(op));
            }
            OpState::MaintenancePing(op) => {
                self.ops.insert(op_id, OpState::MaintenancePing(op));
            }
        }
    }

    #[tracing::instrument(
        name = "dht.state.storage_write",
        level = "debug",
        skip(self, out),
        fields(op_id, stage = ?stage)
    )]
    pub(super) fn handle_storage_write(
        &mut self,
        op_id: OpId,
        stage: StorageStage,
        out: &mut SmallVec<[DhtEffect; 4]>,
    ) {
        if op_id == CLEANUP_OP_ID {
            match stage {
                StorageStage::CleanupActivePrune => {
                    self.cleanup_active = false;
                    self.schedule_active(out);
                }
                StorageStage::CleanupFloorPrune => {
                    self.cleanup_floor = false;
                    self.schedule_floor(out);
                }
                _ => {}
            }
            return;
        }

        let Some(mut op_state) = self.ops.remove(&op_id) else {
            return;
        };
        if !take_pending_storage(op_state.pending_mut(), stage) {
            self.ops.insert(op_id, op_state);
            return;
        }

        match op_state {
            OpState::Put(mut op) => {
                if stage != StorageStage::PutLocalMerge {
                    self.ops.insert(op_id, OpState::Put(op));
                    return;
                }

                op.local_write_complete = true;

                op.frontier.add_candidates(
                    self.routing_table
                        .closest(op.key.as_bytes(), LOOKUP_MAX_QUERIES)
                        .into_iter()
                        .map(|peer| peer.node_id),
                    self.local_id,
                    op.key.as_bytes(),
                );

                self.dispatch_put_lookups(op_id, &mut op, out);
                if self.put_lookup_exhausted(&op) {
                    self.begin_put_store(op_id, &mut op, out);
                }
                self.maybe_complete_put(op_id, op, out);
            }
            OpState::InboundPut(op) => {
                if stage != StorageStage::InboundPutMerge {
                    self.ops.insert(op_id, OpState::InboundPut(op));
                    return;
                }

                out.push(DhtEffect::IoRequest(Box::new(DhtIoRequest::RpcResponse {
                    inbound_id: op.inbound_id,
                    response: DhtResponse::Stored,
                })));
            }
            OpState::Get(op) => {
                if stage == StorageStage::GetRemoteMerge {
                    self.maybe_complete_get(op_id, op, out);
                } else {
                    self.ops.insert(op_id, OpState::Get(op));
                }
            }
            OpState::Bootstrap(op) => {
                self.ops.insert(op_id, OpState::Bootstrap(op));
            }
            OpState::EvictionPing(op) => {
                self.ops.insert(op_id, OpState::EvictionPing(op));
            }
            OpState::MaintenancePing(op) => {
                self.ops.insert(op_id, OpState::MaintenancePing(op));
            }
            OpState::InboundGet(op) => {
                self.ops.insert(op_id, OpState::InboundGet(op));
            }
        }
    }

    #[tracing::instrument(
        name = "dht.state.storage_iter",
        level = "debug",
        skip(self, entries, out),
        fields(op_id, stage = ?stage, index = ?index, page_len = entries.len())
    )]
    pub(super) fn handle_storage_iter(
        &mut self,
        op_id: OpId,
        stage: StorageStage,
        index: DeadlineIndex,
        entries: Vec<DeadlineEntry>,
        out: &mut SmallVec<[DhtEffect; 4]>,
    ) {
        if op_id != CLEANUP_OP_ID {
            return;
        }

        let prune_stage = match (stage, index) {
            (StorageStage::CleanupActiveIter, DeadlineIndex::Active) => {
                StorageStage::CleanupActivePrune
            }
            (StorageStage::CleanupFloorIter, DeadlineIndex::Floor) => {
                StorageStage::CleanupFloorPrune
            }
            (StorageStage::CleanupActiveIter, _) => {
                self.cleanup_active = false;
                return;
            }
            (StorageStage::CleanupFloorIter, _) => {
                self.cleanup_floor = false;
                return;
            }
            _ => return,
        };
        let Some(entry) = entries.into_iter().next() else {
            match index {
                DeadlineIndex::Active => self.cleanup_active = false,
                DeadlineIndex::Floor => self.cleanup_floor = false,
            }
            return;
        };
        if entry.deadline > self.now_secs {
            match index {
                DeadlineIndex::Active => self.cleanup_active = false,
                DeadlineIndex::Floor => self.cleanup_floor = false,
            }
            return;
        }

        out.push(DhtEffect::IoRequest(Box::new(DhtIoRequest::StoragePrune {
            op_id: CLEANUP_OP_ID,
            stage: prune_stage,
            index,
            entry,
            now_secs: self.now_secs,
        })));
    }

    #[tracing::instrument(
        name = "dht.state.storage_error",
        level = "debug",
        skip(self, error, out),
        fields(op_id, stage = ?stage, error = %error)
    )]
    pub(super) fn handle_storage_error(
        &mut self,
        op_id: OpId,
        stage: StorageStage,
        error: DhtIoError,
        out: &mut SmallVec<[DhtEffect; 4]>,
    ) {
        if op_id == CLEANUP_OP_ID {
            match stage {
                StorageStage::CleanupActiveIter | StorageStage::CleanupActivePrune => {
                    self.cleanup_active = false;
                }
                StorageStage::CleanupFloorIter | StorageStage::CleanupFloorPrune => {
                    self.cleanup_floor = false;
                }
                _ => {}
            }
            return;
        }

        let Some(mut op_state) = self.ops.remove(&op_id) else {
            return;
        };
        if !take_pending_storage(op_state.pending_mut(), stage) {
            self.ops.insert(op_id, op_state);
            return;
        }

        match op_state {
            OpState::Put(_) | OpState::Bootstrap(_) => {
                out.push(DhtEffect::Output(DhtOutput::Failed { op_id, error }));
            }
            OpState::Get(mut op) => match stage {
                StorageStage::GetLocalRead => {
                    op.frontier.add_candidates(
                        self.routing_table
                            .closest(op.key.as_bytes(), LOOKUP_MAX_QUERIES)
                            .into_iter()
                            .map(|peer| peer.node_id),
                        self.local_id,
                        op.key.as_bytes(),
                    );
                    self.dispatch_get_requests(op_id, &mut op, out);
                    self.maybe_complete_get(op_id, op, out);
                }
                StorageStage::GetRemoteMerge => {
                    // Read-repair write-back is best-effort: the values are already
                    // signature-validated, so a losing write-back still completes the get.
                    tracing::debug!(op_id, %error, "DHT read-repair write-back failed; completing get");
                    self.maybe_complete_get(op_id, op, out);
                }
                _ => out.push(DhtEffect::Output(DhtOutput::Failed { op_id, error })),
            },
            OpState::InboundGet(op) => {
                out.push(DhtEffect::IoRequest(Box::new(DhtIoRequest::RpcResponse {
                    inbound_id: op.inbound_id,
                    response: storage_error_response(&error),
                })));
            }
            OpState::InboundPut(op) => {
                out.push(DhtEffect::IoRequest(Box::new(DhtIoRequest::RpcResponse {
                    inbound_id: op.inbound_id,
                    response: storage_error_response(&error),
                })));
            }
            OpState::EvictionPing(_) | OpState::MaintenancePing(_) => {}
        }
    }
}
