//! Defines the DHT state machine types: commands, effects, outputs, IO requests and errors.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::time::Duration;

use aruna_core::dht_protocol::{DhtRequest, DhtResponse};
use aruna_core::effects::DhtCompletion;
use aruna_core::events::DhtEntry;
use aruna_core::id::{DhtKeyId, NodeId};
use aruna_core::structs::identity::realm::RealmId;
use aruna_core::trace_context::DistributedTraceContext;
use thiserror::Error;

use super::storage::{DeadlineEntry, DeadlineIndex, StoredEntry};

pub type OpId = u64;
pub type InboundId = u64;

pub const INTERNAL_OP_START: OpId = 1 << 63;
pub const CLEANUP_OP_ID: OpId = 0;

#[derive(Debug, Clone)]
pub enum DhtInput {
    Cmd(DhtCmd),
    Io(DhtIo),
    Clock { now_secs: u64 },
    Tick { now_tick: u64, now_secs: u64 },
}

#[derive(Debug, Clone)]
pub enum DhtCmd {
    Put {
        op_id: OpId,
        key: DhtKeyId,
        realm_id: RealmId,
        value: Vec<u8>,
        ttl: Duration,
        trace_context: Option<DistributedTraceContext>,
    },
    Get {
        op_id: OpId,
        key: DhtKeyId,
        realm_filter: Option<RealmId>,
        completion: DhtCompletion,
        trace_context: Option<DistributedTraceContext>,
    },
    /// Releases an operation whose deadline elapsed or whose caller went away.
    Cancel {
        op_id: OpId,
        error: DhtIoError,
    },
    Bootstrap {
        op_id: OpId,
        nodes: Vec<NodeId>,
        trace_context: Option<DistributedTraceContext>,
    },
    RoutingTableSize {
        op_id: OpId,
    },
    AddPeer {
        node_id: NodeId,
    },
}

#[derive(Debug, Clone)]
pub enum DhtEffect {
    IoRequest(Box<DhtIoRequest>),
    Output(DhtOutput),
}

#[derive(Debug, Clone)]
pub enum DhtOutput {
    Completed { op_id: OpId, result: DhtOutputValue },
    Failed { op_id: OpId, error: DhtIoError },
}

#[derive(Debug, Clone)]
pub enum DhtOutputValue {
    Unit,
    PutStored {
        stats: DhtPutStats,
    },
    GetValues {
        values: Vec<DhtEntry>,
        stats: DhtGetStats,
    },
    RoutingTableSize(usize),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DhtPutStats {
    pub remote_attempt_count: usize,
    pub remote_store_count: usize,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum GetCompletedReason {
    LocalValue,
    RemoteValue,
    LookupExhausted,
    FirstUsable,
}

impl GetCompletedReason {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::LocalValue => "local_value",
            Self::RemoteValue => "remote_value",
            Self::LookupExhausted => "lookup_exhausted",
            Self::FirstUsable => "first_usable",
        }
    }
}

#[derive(Debug, Clone)]
pub struct DhtPeerError {
    pub peer: NodeId,
    pub error: String,
}

#[derive(Debug, Clone)]
pub struct DhtGetStats {
    pub completed_reason: GetCompletedReason,
    pub local_value_count: usize,
    pub remote_value_count: usize,
    pub queried_peer_count: usize,
    pub queried_peers: Vec<NodeId>,
    pub queried_peers_truncated: bool,
    pub peer_error_count: usize,
    pub peer_errors: Vec<DhtPeerError>,
    pub peer_errors_truncated: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum RpcPhase {
    PutLookup,
    PutStore,
    GetLookup,
    Bootstrap,
    EvictionPing,
    MaintenancePing,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum StorageStage {
    PutRevision,
    PutLocalRead,
    PutLocalMerge,
    GetLocalRead,
    GetRemoteMerge,
    InboundGetRead,
    InboundPutRead,
    InboundPutMerge,
    CleanupActiveIter,
    CleanupFloorIter,
    CleanupActivePrune,
    CleanupFloorPrune,
}

#[derive(Debug, Clone)]
#[expect(
    clippy::large_enum_variant,
    reason = "boxing the large variant would allocate for every DHT request"
)]
pub enum DhtIoRequest {
    RpcRequest {
        op_id: OpId,
        phase: RpcPhase,
        peer: NodeId,
        request: DhtRequest,
        trace_context: Option<DistributedTraceContext>,
    },
    RpcResponse {
        inbound_id: InboundId,
        response: DhtResponse,
    },
    DropInbound {
        inbound_id: InboundId,
    },
    StorageRead {
        op_id: OpId,
        stage: StorageStage,
        key: DhtKeyId,
        realm_filter: Option<RealmId>,
        now_secs: u64,
    },
    StorageRevision {
        op_id: OpId,
        stage: StorageStage,
    },
    StorageMerge {
        op_id: OpId,
        stage: StorageStage,
        key: DhtKeyId,
        entries: Vec<StoredEntry>,
    },
    StorageIter {
        op_id: OpId,
        stage: StorageStage,
        index: DeadlineIndex,
        limit: usize,
    },
    StoragePrune {
        op_id: OpId,
        stage: StorageStage,
        index: DeadlineIndex,
        entry: DeadlineEntry,
        now_secs: u64,
    },
}

#[derive(Debug, Clone)]
#[expect(
    clippy::large_enum_variant,
    reason = "boxing the large variant would allocate for every DHT answer"
)]
pub enum DhtIo {
    RpcResponse {
        op_id: OpId,
        phase: RpcPhase,
        peer: NodeId,
        response: DhtResponse,
    },
    RpcError {
        op_id: OpId,
        phase: RpcPhase,
        peer: NodeId,
        error: DhtIoError,
    },
    InboundRequest {
        inbound_id: InboundId,
        peer: NodeId,
        request: DhtRequest,
        trace_context: Option<DistributedTraceContext>,
    },
    InboundReadError {
        inbound_id: InboundId,
        error: DhtIoError,
    },
    InboundDropped {
        inbound_id: InboundId,
    },
    StorageReadResult {
        op_id: OpId,
        stage: StorageStage,
        entries: Vec<StoredEntry>,
    },
    StorageRevisionResult {
        op_id: OpId,
        stage: StorageStage,
        revision: u64,
    },
    StorageWriteResult {
        op_id: OpId,
        stage: StorageStage,
    },
    StorageIterResult {
        op_id: OpId,
        stage: StorageStage,
        index: DeadlineIndex,
        entries: Vec<DeadlineEntry>,
    },
    StorageError {
        op_id: OpId,
        stage: StorageStage,
        error: DhtIoError,
    },
    PeerSeen {
        peer: NodeId,
    },
}

#[derive(Debug, Clone, Error)]
pub enum DhtIoError {
    #[error("queue full")]
    QueueFull,
    #[error("shutdown")]
    Shutdown,
    #[error("timeout")]
    Timeout,
    #[error("network error: {0}")]
    Network(String),
    #[error("storage error: {0}")]
    Storage(String),
    #[error("invalid response: {0}")]
    InvalidResponse(String),
    #[error("invalid request: {0}")]
    InvalidRequest(String),
    #[error("storage full")]
    StorageFull,
}

impl DhtIoError {
    pub fn network(error: impl std::fmt::Display) -> Self {
        Self::Network(error.to_string())
    }

    pub fn storage(error: impl std::fmt::Display) -> Self {
        Self::Storage(error.to_string())
    }

    pub fn invalid_response(error: impl std::fmt::Display) -> Self {
        Self::InvalidResponse(error.to_string())
    }

    pub fn invalid_request(error: impl std::fmt::Display) -> Self {
        Self::InvalidRequest(error.to_string())
    }
}

impl From<tokio::time::error::Elapsed> for DhtIoError {
    fn from(_: tokio::time::error::Elapsed) -> Self {
        Self::Timeout
    }
}

impl From<std::io::Error> for DhtIoError {
    fn from(error: std::io::Error) -> Self {
        Self::network(error)
    }
}

impl From<postcard::Error> for DhtIoError {
    fn from(error: postcard::Error) -> Self {
        Self::invalid_response(error)
    }
}

pub(crate) fn dht_input_kind(input: &DhtInput) -> &'static str {
    match input {
        DhtInput::Cmd(cmd) => dht_cmd_kind(cmd),
        DhtInput::Io(io) => dht_io_kind(io),
        DhtInput::Clock { .. } => "clock",
        DhtInput::Tick { .. } => "tick",
    }
}

pub(crate) fn dht_cmd_kind(cmd: &DhtCmd) -> &'static str {
    match cmd {
        DhtCmd::Put { .. } => "put",
        DhtCmd::Get { .. } => "get",
        DhtCmd::Cancel { .. } => "cancel",
        DhtCmd::Bootstrap { .. } => "bootstrap",
        DhtCmd::RoutingTableSize { .. } => "routing_table_size",
        DhtCmd::AddPeer { .. } => "add_peer",
    }
}

pub(crate) fn dht_io_kind(io: &DhtIo) -> &'static str {
    match io {
        DhtIo::RpcResponse { .. } => "rpc_response",
        DhtIo::RpcError { .. } => "rpc_error",
        DhtIo::InboundRequest { .. } => "inbound_request",
        DhtIo::InboundReadError { .. } => "inbound_read_error",
        DhtIo::InboundDropped { .. } => "inbound_dropped",
        DhtIo::StorageReadResult { .. } => "storage_read_result",
        DhtIo::StorageRevisionResult { .. } => "storage_revision_result",
        DhtIo::StorageWriteResult { .. } => "storage_write_result",
        DhtIo::StorageIterResult { .. } => "storage_iter_result",
        DhtIo::StorageError { .. } => "storage_error",
        DhtIo::PeerSeen { .. } => "peer_seen",
    }
}

pub(crate) fn io_op_id(io: &DhtIo) -> Option<OpId> {
    match io {
        DhtIo::RpcResponse { op_id, .. }
        | DhtIo::RpcError { op_id, .. }
        | DhtIo::StorageReadResult { op_id, .. }
        | DhtIo::StorageRevisionResult { op_id, .. }
        | DhtIo::StorageWriteResult { op_id, .. }
        | DhtIo::StorageIterResult { op_id, .. }
        | DhtIo::StorageError { op_id, .. } => Some(*op_id),
        DhtIo::InboundRequest { .. }
        | DhtIo::InboundReadError { .. }
        | DhtIo::InboundDropped { .. }
        | DhtIo::PeerSeen { .. } => None,
    }
}

pub(crate) fn io_inbound_id(io: &DhtIo) -> Option<InboundId> {
    match io {
        DhtIo::InboundRequest { inbound_id, .. }
        | DhtIo::InboundReadError { inbound_id, .. }
        | DhtIo::InboundDropped { inbound_id } => Some(*inbound_id),
        DhtIo::RpcResponse { .. }
        | DhtIo::RpcError { .. }
        | DhtIo::StorageReadResult { .. }
        | DhtIo::StorageRevisionResult { .. }
        | DhtIo::StorageWriteResult { .. }
        | DhtIo::StorageIterResult { .. }
        | DhtIo::StorageError { .. }
        | DhtIo::PeerSeen { .. } => None,
    }
}
