//! Runs the DHT driver loop that drives the state machine and its RPC and storage work.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::{BTreeSet, HashMap, HashSet};
use std::sync::Arc;
use std::time::{Duration, Instant};

use aruna_core::effects::DhtGetOptions;
use aruna_core::effects::{Effect, StorageEffect};
use aruna_core::events::{Event, StorageEvent};
use aruna_core::handle::StoragePort;
use aruna_core::id::{DhtKeyId, NodeId};
use aruna_core::keyspaces::DHT_KEYSPACE;
use aruna_core::structs::identity::realm::RealmId;
use aruna_core::trace_context::DistributedTraceContext;
use byteview::ByteView;
use crossfire::{AsyncRx, MAsyncTx, MTx, mpsc};
use iroh::Endpoint;
use iroh::endpoint::{RecvStream, SendStream};
use tokio::sync::oneshot;
use tokio::time::{Instant as TokioInstant, MissedTickBehavior};
use tokio_util::sync::CancellationToken;
use tokio_util::task::TaskTracker;
use tracing::{Instrument, Span, debug, debug_span, field, info_span, trace, warn};
use tracing_opentelemetry::OpenTelemetrySpanExt;

use super::constants::{
    CMD_CHANNEL_CAPACITY, DRIVER_TICK_INTERVAL, IO_EVENT_CAPACITY, MAX_INBOUND_RPCS, RPC_TIMEOUT,
};
use super::protocol::{
    CLEANUP_OP_ID, DhtCmd, DhtEffect, DhtInput, DhtIo, DhtIoError, DhtIoRequest, DhtOutput,
    DhtOutputValue, InboundId, OpId, RpcPhase, StorageStage, dht_input_kind, dht_io_kind,
    io_inbound_id, io_op_id,
};
use super::rpc::{
    DhtRequest, DhtResponse, ErrorCode, read_stream_request, request_kind, response_kind,
    rpc_request, write_stream_response,
};
use super::state::DhtStateMachine;
use super::storage::{
    DeadlineEntry, DeadlineIndex, DhtClock, DhtClockError, StoredEntry, decode_entries,
    validate_entries,
};
use crate::connection_pool::ConnectionPool;
use aruna_core::telemetry::{current_trace_context, duration_ms, extract_trace_context};

#[path = "transactions.rs"]
mod transactions;

use transactions::{
    RevisionRequest, StorageLocks, StorageMutation, TransactionFailure, iter_deadlines,
    mutate_storage_checked, run_revision_allocator, run_storage_io, send_storage_effect,
};

pub type CallerOutcome = std::result::Result<DhtOutputValue, DhtIoError>;
pub type InboundDhtStream = (SendStream, RecvStream, NodeId);

pub type DriverCmdSender = MTx<mpsc::Array<DriverCmd>>;
pub type DriverCmdReceiver = AsyncRx<mpsc::Array<DriverCmd>>;
pub type InboundSender = MTx<mpsc::Array<InboundDhtStream>>;
pub type InboundReceiver = AsyncRx<mpsc::Array<InboundDhtStream>>;

type IoSender = MAsyncTx<mpsc::Array<DhtIo>>;
type IoReceiver = AsyncRx<mpsc::Array<DhtIo>>;

pub struct DhtDriver {
    state: DhtStateMachine,
    clock: DhtClock,
    clock_diverged: bool,
    endpoint: Endpoint,
    connection_pool: ConnectionPool,
    storage: Arc<dyn StoragePort>,
    storage_locks: Arc<StorageLocks>,
    /// Running storage work; each task keeps the store open.
    storage_tasks: TaskTracker,
    cmd_rx: DriverCmdReceiver,
    inbound_rx: InboundReceiver,
    io_tx: IoSender,
    io_rx: IoReceiver,
    shutdown: CancellationToken,
    now_tick: u64,
    pending_callers: HashMap<OpId, oneshot::Sender<CallerOutcome>>,
    deadlines: OpDeadlines,
    op_spans: HashMap<OpId, Span>,
    next_op_id: OpId,
    inbound_contexts: HashMap<InboundId, Option<SendStream>>,
    inbound_spans: HashMap<InboundId, Span>,
    next_inbound_id: InboundId,
    revision_tx: tokio::sync::mpsc::Sender<RevisionRequest>,
    revision_task: tokio::task::JoinHandle<()>,
}

impl DhtDriver {
    pub fn new(state: DhtStateMachine, parts: DriverParts) -> Self {
        let clock = DhtClock::from_secs(state.clock_secs());
        Self::with_clock(state, clock, parts)
    }

    pub(crate) fn with_clock(state: DhtStateMachine, clock: DhtClock, parts: DriverParts) -> Self {
        let DriverParts {
            endpoint,
            storage,
            connection_pool,
            cmd_rx,
            inbound_rx,
            shutdown,
        } = parts;
        let (io_tx, io_rx) = mpsc::bounded_async(IO_EVENT_CAPACITY);
        let (revision_tx, revision_rx) = tokio::sync::mpsc::channel(CMD_CHANNEL_CAPACITY);
        let revision_task = tokio::spawn(run_revision_allocator(
            storage.clone(),
            io_tx.clone(),
            revision_rx,
            shutdown.clone(),
        ));

        Self {
            state,
            clock,
            clock_diverged: false,
            endpoint,
            connection_pool,
            storage,
            storage_locks: Arc::new(StorageLocks::default()),
            storage_tasks: TaskTracker::new(),
            cmd_rx,
            inbound_rx,
            io_tx,
            io_rx,
            shutdown,
            now_tick: 0,
            pending_callers: HashMap::new(),
            deadlines: OpDeadlines::default(),
            op_spans: HashMap::new(),
            next_op_id: 1,
            inbound_contexts: HashMap::new(),
            inbound_spans: HashMap::new(),
            next_inbound_id: 1,
            revision_tx,
            revision_task,
        }
    }

    #[tracing::instrument(name = "dht.driver.run", level = "debug", skip(self))]
    pub async fn run(mut self) {
        let mut ticker = tokio::time::interval(DRIVER_TICK_INTERVAL);
        ticker.set_missed_tick_behavior(MissedTickBehavior::Skip);
        let _ = ticker.tick().await;
        let mut next_lane = DriverLane::Command;

        let terminal_error = loop {
            let (event, following_lane) = next_driver_event(
                next_lane,
                &self.shutdown,
                &mut ticker,
                self.deadlines.next(),
                &mut self.cmd_rx,
                &mut self.inbound_rx,
                &mut self.io_rx,
            )
            .await;
            next_lane = following_lane;

            if matches!(&event, DriverEvent::Shutdown | DriverEvent::Closed) {
                break DhtIoError::Shutdown;
            }
            self.release_expired();
            self.release_abandoned();
            let now_secs = match self.clock.now_secs() {
                Ok(now_secs) => {
                    self.clock_diverged = false;
                    now_secs
                }
                Err(error) => {
                    if !self.clock_diverged {
                        warn!(error = %error, "DHT clock diverged; failing new operations until it re-anchors");
                        self.clock_diverged = true;
                    }
                    if let DriverEvent::Command(cmd) = event {
                        // A mutation must not be stamped under an unstable clock;
                        // fail loudly but keep the driver alive to recover.
                        reject_driver_cmd(cmd, clock_error(error));
                        continue;
                    }
                    // In-flight work still resolves on the last ratcheted time.
                    self.clock.current_secs()
                }
            };
            match event {
                DriverEvent::Shutdown | DriverEvent::Closed => break DhtIoError::Shutdown,
                DriverEvent::Command(cmd) => {
                    self.process_input(DhtInput::Clock { now_secs });
                    self.handle_driver_cmd(cmd);
                }
                DriverEvent::Inbound(inbound) => self.handle_inbound_stream(inbound),
                DriverEvent::Io(io) => {
                    self.process_input(DhtInput::Clock { now_secs });
                    self.handle_worker_io(io);
                }
                DriverEvent::Tick => {
                    self.now_tick = self.now_tick.saturating_add(1);
                    self.process_input(DhtInput::Tick {
                        now_tick: self.now_tick,
                        now_secs,
                    });
                }
                DriverEvent::Deadline => {}
            }
        };

        self.revision_task.abort();
        let _ = (&mut self.revision_task).await;
        self.fail_pending_callers(terminal_error.clone());
        let buffered = self.cmd_rx.len();
        for _ in 0..buffered {
            let Ok(cmd) = self.cmd_rx.try_recv() else {
                break;
            };
            reject_driver_cmd(cmd, terminal_error.clone());
        }
        self.inbound_contexts.clear();
        // Nothing reads the answers of the last storage work, and the store closes after this.
        drop(self.io_rx);
        self.storage_tasks.close();
        self.storage_tasks.wait().await;
    }

    #[tracing::instrument(
        name = "dht.driver.process_input",
        level = "trace",
        skip(self),
        fields(input = dht_input_kind(&input))
    )]
    fn process_input(&mut self, input: DhtInput) {
        let effects = self.state.step(input);
        for effect in effects {
            self.handle_effect(effect);
        }
        self.cleanup_finished_spans();
    }

    #[tracing::instrument(
        name = "dht.driver.process_input_for_op",
        level = "trace",
        skip(self),
        fields(op_id, input = dht_input_kind(&input))
    )]
    fn process_op_input(&mut self, op_id: OpId, input: DhtInput) {
        if let Some(span) = self.op_spans.get(&op_id).cloned() {
            let _guard = span.enter();
            self.process_input(input);
        } else {
            self.process_input(input);
        }
    }

    #[tracing::instrument(
        name = "dht.driver.process_input_for_io",
        level = "debug",
        skip(self, io),
        fields(io = dht_io_kind(&io), op_id = ?io_op_id(&io), inbound_id = ?io_inbound_id(&io))
    )]
    fn process_io_input(&mut self, io: DhtIo) {
        if let Some(span) = self.span_for_io(&io) {
            let _guard = span.enter();
            self.process_input(DhtInput::Io(io));
        } else {
            self.process_input(DhtInput::Io(io));
        }
    }

    #[tracing::instrument(
        name = "dht.driver.command",
        level = "debug",
        skip(self),
        fields(command = ?cmd)
    )]
    fn handle_driver_cmd(&mut self, cmd: DriverCmd) {
        match cmd {
            DriverCmd::Put {
                key,
                realm_id,
                value,
                ttl,
                trace_context,
                reply,
            } => {
                let op_id = self.register_caller(reply);
                let span = info_span!(
                    "dht.operation",
                    "otel.kind" = "internal",
                    "otel.status_code" = field::Empty,
                    "otel.status_description" = field::Empty,
                    op_id,
                    operation = "put",
                    key = %key,
                    realm_id = %realm_id,
                    value_len = value.len(),
                    ttl_secs = ttl.as_secs(),
                );
                if let Some(trace_context) = trace_context.as_ref() {
                    let _ = span.set_parent(extract_trace_context(trace_context));
                }
                self.op_spans.insert(op_id, span);
                self.process_op_input(
                    op_id,
                    DhtInput::Cmd(DhtCmd::Put {
                        op_id,
                        key,
                        realm_id,
                        value,
                        ttl,
                        trace_context,
                    }),
                );
            }
            DriverCmd::Get {
                key,
                realm_filter,
                options,
                trace_context,
                reply,
            } => {
                let op_id = self.register_caller(reply);
                let span = info_span!(
                    "dht.operation",
                    "otel.kind" = "internal",
                    "otel.status_code" = field::Empty,
                    "otel.status_description" = field::Empty,
                    op_id,
                    operation = "get",
                    key = %key,
                    realm_id = ?realm_filter,
                    deadline_ms = duration_ms(options.deadline),
                );
                if let Some(trace_context) = trace_context.as_ref() {
                    let _ = span.set_parent(extract_trace_context(trace_context));
                }
                self.op_spans.insert(op_id, span);
                self.deadlines
                    .insert(op_id, TokioInstant::now() + options.deadline);
                if options.presence.is_none() {
                    self.deadlines.shared.insert(op_id);
                }
                self.process_op_input(
                    op_id,
                    DhtInput::Cmd(DhtCmd::Get {
                        op_id,
                        key,
                        realm_filter,
                        completion: options.completion,
                        trace_context,
                    }),
                );
            }
            DriverCmd::Bootstrap {
                nodes,
                trace_context,
                reply,
            } => {
                let op_id = self.register_caller(reply);
                let span = info_span!(
                    "dht.operation",
                    "otel.kind" = "internal",
                    "otel.status_code" = field::Empty,
                    "otel.status_description" = field::Empty,
                    op_id,
                    operation = "bootstrap",
                    node_count = nodes.len(),
                );
                if let Some(trace_context) = trace_context.as_ref() {
                    let _ = span.set_parent(extract_trace_context(trace_context));
                }
                self.op_spans.insert(op_id, span);
                self.process_op_input(
                    op_id,
                    DhtInput::Cmd(DhtCmd::Bootstrap {
                        op_id,
                        nodes,
                        trace_context,
                    }),
                );
            }
            DriverCmd::RoutingTableSize {
                trace_context,
                reply,
            } => {
                let op_id = self.register_caller(reply);
                let span = info_span!(
                    "dht.operation",
                    "otel.kind" = "internal",
                    "otel.status_code" = field::Empty,
                    "otel.status_description" = field::Empty,
                    op_id,
                    operation = "routing_table_size",
                );
                if let Some(trace_context) = trace_context.as_ref() {
                    let _ = span.set_parent(extract_trace_context(trace_context));
                }
                self.op_spans.insert(op_id, span);
                self.process_op_input(op_id, DhtInput::Cmd(DhtCmd::RoutingTableSize { op_id }));
            }
            DriverCmd::AddPeer { node_id } => {
                self.process_input(DhtInput::Cmd(DhtCmd::AddPeer { node_id }));
            }
        }
    }

    #[tracing::instrument(
        name = "dht.driver.register_caller",
        level = "trace",
        skip(self, reply)
    )]
    fn register_caller(&mut self, reply: oneshot::Sender<CallerOutcome>) -> OpId {
        let op_id = self.next_op_id;
        self.next_op_id = self.next_op_id.saturating_add(1);
        self.pending_callers.insert(op_id, reply);
        op_id
    }

    #[tracing::instrument(
        name = "dht.driver.effect",
        level = "debug",
        skip(self, effect),
        fields(effect = dht_effect_kind(&effect))
    )]
    fn handle_effect(&mut self, effect: DhtEffect) {
        match effect {
            DhtEffect::IoRequest(request) => {
                let span = self.span_for_request(&request);
                if let Some(span) = span {
                    let _guard = span.enter();
                    self.dispatch_io_request(*request);
                } else {
                    self.dispatch_io_request(*request);
                }
            }
            DhtEffect::Output(output) => {
                let span = self.op_spans.get(&output_op_id(&output)).cloned();
                if let Some(span) = span {
                    let _guard = span.enter();
                    self.handle_output(output);
                } else {
                    self.handle_output(output);
                }
            }
        }
    }

    #[tracing::instrument(
        name = "dht.driver.output",
        level = "debug",
        skip(self, output),
        fields(op_id = output_op_id(&output), output = dht_output_kind(&output))
    )]
    fn handle_output(&mut self, output: DhtOutput) {
        self.deadlines.remove(output_op_id(&output));
        match output {
            DhtOutput::Completed { op_id, result } => {
                if let Some(span) = self.op_spans.get(&op_id) {
                    span.record("otel.status_code", "OK");
                }
                if let Some(reply) = self.pending_callers.remove(&op_id) {
                    let _ = reply.send(Ok(result));
                }
            }
            DhtOutput::Failed { op_id, error } => {
                if let Some(span) = self.op_spans.get(&op_id) {
                    span.record("otel.status_code", "ERROR");
                    span.record("otel.status_description", field::display(error.to_string()));
                }
                if let Some(reply) = self.pending_callers.remove(&op_id) {
                    let _ = reply.send(Err(error));
                }
            }
        }
    }

    #[tracing::instrument(name = "dht.driver.fail_pending", level = "debug", skip(self))]
    fn fail_pending_callers(&mut self, error: DhtIoError) {
        let waiting: Vec<_> = self.pending_callers.drain().collect();
        for (_, sender) in waiting {
            let _ = sender.send(Err(error.clone()));
        }
        self.deadlines = OpDeadlines::default();
        self.op_spans.clear();
    }

    /// Releases every operation whose wall-clock budget elapsed. Completed cache
    /// write-backs are already durable; only the live lookup is dropped.
    fn release_expired(&mut self) {
        for op_id in self.deadlines.expired(TokioInstant::now()) {
            debug!(op_id, outcome = "deadline", "releasing DHT operation");
            self.cancel_op(op_id, DhtIoError::Timeout);
        }
    }

    /// Releases reads whose caller stopped waiting, so a dropped request cannot
    /// leave a lookup consuming connection attempts. Only deadline-carrying
    /// reads qualify; an accepted put still finishes storing.
    fn release_abandoned(&mut self) {
        let abandoned: Vec<OpId> = self
            .pending_callers
            .iter()
            .filter(|(op_id, reply)| reply.is_closed() && self.deadlines.contains(**op_id))
            .map(|(op_id, _)| *op_id)
            .collect();
        for op_id in abandoned {
            debug!(op_id, outcome = "caller_gone", "releasing DHT operation");
            self.deadlines.remove(op_id);
            self.pending_callers.remove(&op_id);
            self.process_input(DhtInput::Cmd(DhtCmd::Cancel {
                op_id,
                error: DhtIoError::Timeout,
            }));
        }
    }

    #[tracing::instrument(name = "dht.driver.cancel_op", level = "debug", skip(self))]
    fn cancel_op(&mut self, op_id: OpId, error: DhtIoError) {
        self.deadlines.remove(op_id);
        self.process_input(DhtInput::Cmd(DhtCmd::Cancel {
            op_id,
            error: error.clone(),
        }));
        if let Some(reply) = self.pending_callers.remove(&op_id) {
            let _ = reply.send(Err(error));
            self.op_spans.remove(&op_id);
        }
    }

    #[tracing::instrument(name = "dht.driver.cleanup_spans", level = "trace", skip(self))]
    fn cleanup_finished_spans(&mut self) {
        let finished: Vec<_> = self
            .op_spans
            .keys()
            .copied()
            .filter(|op_id| {
                *op_id != CLEANUP_OP_ID
                    && !self.state.contains_op(*op_id)
                    && !self.pending_callers.contains_key(op_id)
            })
            .collect();
        for op_id in finished {
            self.op_spans.remove(&op_id);
        }
    }

    fn span_for_io(&self, io: &DhtIo) -> Option<Span> {
        match io {
            DhtIo::RpcResponse { op_id, .. }
            | DhtIo::RpcError { op_id, .. }
            | DhtIo::StorageReadResult { op_id, .. }
            | DhtIo::StorageRevisionResult { op_id, .. }
            | DhtIo::StorageWriteResult { op_id, .. }
            | DhtIo::StorageIterResult { op_id, .. }
            | DhtIo::StorageError { op_id, .. } => self.op_spans.get(op_id).cloned(),
            DhtIo::InboundRequest { inbound_id, .. }
            | DhtIo::InboundReadError { inbound_id, .. }
            | DhtIo::InboundDropped { inbound_id } => self.inbound_spans.get(inbound_id).cloned(),
            DhtIo::PeerSeen { .. } => None,
        }
    }

    fn span_for_request(&mut self, request: &DhtIoRequest) -> Option<Span> {
        match request {
            DhtIoRequest::RpcRequest { op_id, .. }
            | DhtIoRequest::StorageRead { op_id, .. }
            | DhtIoRequest::StorageRevision { op_id, .. }
            | DhtIoRequest::StorageMerge { op_id, .. }
            | DhtIoRequest::StorageIter { op_id, .. }
            | DhtIoRequest::StoragePrune { op_id, .. } => {
                if *op_id == CLEANUP_OP_ID {
                    return None;
                }
                if !self.op_spans.contains_key(op_id) {
                    let span = debug_span!(
                        "dht.operation",
                        "otel.kind" = "internal",
                        "otel.status_code" = field::Empty,
                        "otel.status_description" = field::Empty,
                        op_id = *op_id,
                        operation = internal_operation_kind(request),
                    );
                    self.op_spans.insert(*op_id, span);
                }
                self.op_spans.get(op_id).cloned()
            }
            DhtIoRequest::RpcResponse { inbound_id, .. }
            | DhtIoRequest::DropInbound { inbound_id } => {
                self.inbound_spans.get(inbound_id).cloned()
            }
        }
    }

    #[tracing::instrument(
        name = "dht.driver.inbound_stream",
        level = "debug",
        skip(self, inbound),
        fields(peer = %inbound.2)
    )]
    fn handle_inbound_stream(&mut self, inbound: InboundDhtStream) {
        let (mut send, mut recv, peer) = inbound;
        if self.inbound_contexts.len() >= MAX_INBOUND_RPCS {
            warn!(peer = %peer, "Dropping inbound DHT stream: active RPC limit reached");
            let _ = send.finish();
            let _ = recv.stop(0u32.into());
            return;
        }
        let inbound_id = self.next_inbound_id;
        self.next_inbound_id = self.next_inbound_id.saturating_add(1);

        self.inbound_contexts.insert(inbound_id, Some(send));

        let io_tx = self.io_tx.clone();
        tokio::spawn(async move {
            let started = Instant::now();
            match tokio::time::timeout(RPC_TIMEOUT, read_stream_request(&mut recv)).await {
                Ok(Ok((trace_context, request))) => {
                    let _ = io_tx
                        .send(DhtIo::InboundRequest {
                            inbound_id,
                            peer,
                            request,
                            trace_context,
                        })
                        .await;
                }
                Ok(Err(error)) => {
                    warn!(
                        event = "dht.rpc.inbound_read_failed",
                        inbound_id,
                        peer = %peer,
                        duration_ms = duration_ms(started.elapsed()),
                        error = %error,
                        "Failed to read inbound DHT RPC request"
                    );
                    let _ = io_tx
                        .send(DhtIo::InboundReadError { inbound_id, error })
                        .await;
                }
                Err(error) => {
                    warn!(
                        event = "dht.rpc.inbound_read_timeout",
                        inbound_id,
                        peer = %peer,
                        duration_ms = duration_ms(started.elapsed()),
                        timeout_ms = duration_ms(RPC_TIMEOUT),
                        error = %error,
                        "Timed out reading inbound DHT RPC request"
                    );
                    let _ = io_tx
                        .send(DhtIo::InboundReadError {
                            inbound_id,
                            error: error.into(),
                        })
                        .await;
                }
            }
        });
    }

    #[tracing::instrument(
        name = "dht.driver.worker_io",
        level = "debug",
        skip(self, io),
        fields(io = dht_io_kind(&io), op_id = ?io_op_id(&io), inbound_id = ?io_inbound_id(&io))
    )]
    fn handle_worker_io(&mut self, io: DhtIo) {
        if let DhtIo::InboundRequest {
            inbound_id,
            peer,
            request,
            trace_context,
        } = io
        {
            let span = info_span!(
                "dht.rpc.receive",
                "otel.kind" = "server",
                peer = %peer,
                request = request_kind(&request),
            );
            if let Some(trace_context) = trace_context.as_ref() {
                let _ = span.set_parent(extract_trace_context(trace_context));
            }
            self.inbound_spans.insert(inbound_id, span.clone());
            {
                let _guard = span.enter();
                trace!(
                    event = "dht.rpc.received",
                    peer = %peer,
                    request = request_kind(&request),
                    "Received inbound DHT RPC"
                );
            }
            self.process_io_input(DhtIo::InboundRequest {
                inbound_id,
                peer,
                request,
                trace_context,
            });
            return;
        }

        if let DhtIo::InboundReadError { inbound_id, error } = io {
            let maybe_send = self
                .inbound_contexts
                .get_mut(&inbound_id)
                .and_then(Option::take);
            let io_tx = self.io_tx.clone();
            let span = self.inbound_spans.get(&inbound_id).cloned();
            let future = async move {
                if let Some(mut send) = maybe_send
                    && let Err(error) = write_stream_response(
                        &mut send,
                        &DhtResponse::Error {
                            code: ErrorCode::InvalidRequest,
                            message: error.to_string(),
                        },
                    )
                    .await
                {
                    warn!(
                        inbound_id,
                        error = %error,
                        "Failed to dispatch inbound DHT read-error response"
                    );
                }

                let _ = io_tx.send(DhtIo::InboundDropped { inbound_id }).await;
            };
            if let Some(span) = span {
                tokio::spawn(future.instrument(span));
            } else {
                tokio::spawn(future);
            }
            return;
        }

        if let DhtIo::InboundDropped { inbound_id } = io {
            self.inbound_contexts.remove(&inbound_id);
            self.process_io_input(DhtIo::InboundDropped { inbound_id });
            self.inbound_spans.remove(&inbound_id);
            return;
        }

        self.process_io_input(io);
    }

    #[tracing::instrument(
        name = "dht.driver.io_request",
        level = "debug",
        skip(self, request),
        fields(request = io_request_kind(&request), op_id = ?request_op_id(&request), inbound_id = ?request_inbound_id(&request))
    )]
    fn dispatch_io_request(&mut self, request: DhtIoRequest) {
        match request {
            DhtIoRequest::RpcRequest {
                op_id,
                phase,
                peer,
                request,
                trace_context,
            } => self.dispatch_rpc_request(op_id, phase, peer, request, trace_context),
            DhtIoRequest::RpcResponse {
                inbound_id,
                response,
            } => self.dispatch_rpc_response(inbound_id, response),
            DhtIoRequest::DropInbound { inbound_id } => self.dispatch_drop_inbound(inbound_id),
            DhtIoRequest::StorageRead {
                op_id,
                stage,
                key,
                realm_filter,
                now_secs,
            } => self.dispatch_storage_read(op_id, stage, key, realm_filter, now_secs),
            DhtIoRequest::StorageRevision { op_id, stage } => {
                self.dispatch_storage_revision(op_id, stage)
            }
            DhtIoRequest::StorageMerge {
                op_id,
                stage,
                key,
                entries,
            } => self.dispatch_storage_merge(op_id, stage, key, entries),
            DhtIoRequest::StorageIter {
                op_id,
                stage,
                index,
                limit,
            } => self.dispatch_storage_iter(op_id, stage, index, limit),
            DhtIoRequest::StoragePrune {
                op_id,
                stage,
                index,
                entry,
                now_secs,
            } => self.dispatch_storage_prune(op_id, stage, index, entry, now_secs),
        }
    }

    #[tracing::instrument(
        name = "dht.driver.rpc_request.dispatch",
        level = "debug",
        skip(self, request, trace_context),
        fields(op_id, phase = ?phase, peer = %peer, request = request_kind(&request))
    )]
    fn dispatch_rpc_request(
        &self,
        op_id: OpId,
        phase: RpcPhase,
        peer: NodeId,
        request: DhtRequest,
        trace_context: Option<DistributedTraceContext>,
    ) {
        let endpoint = self.endpoint.clone();
        let io_tx = self.io_tx.clone();
        trace!(
            event = "dht.rpc.dispatch",
            op_id,
            phase = ?phase,
            peer = %peer,
            request = request_kind(&request),
            "Dispatching outbound DHT RPC"
        );
        let connection_pool = self.connection_pool.clone();
        let patience = self.deadlines.patience(op_id, TokioInstant::now());
        let current_parent = Span::current();
        let span = info_span!(
            "dht.rpc.request",
            "otel.kind" = "client",
            "otel.status_code" = field::Empty,
            "otel.status_description" = field::Empty,
            "network.transport" = "quic",
            "rpc.system" = "aruna-dht",
            "iroh.alpn" = "aruna/dht/2",
            "iroh.connect_ms" = field::Empty,
            "iroh.open_bi_ms" = field::Empty,
            "iroh.write_request_ms" = field::Empty,
            "iroh.wait_response_header_ms" = field::Empty,
            "iroh.read_response_body_ms" = field::Empty,
            "iroh.total_ms" = field::Empty,
            "iroh.request_bytes" = field::Empty,
            "iroh.response_bytes" = field::Empty,
            "iroh.selected_address" = field::Empty,
            "iroh.rtt_ms" = field::Empty,
            op_id,
            phase = ?phase,
            peer = %peer,
            request = request_kind(&request),
        );
        if current_parent.is_disabled()
            && let Some(trace_context) = trace_context.as_ref()
        {
            let _ = span.set_parent(extract_trace_context(trace_context));
        }
        tokio::spawn(
            async move {
                let outbound_trace_context = current_trace_context().or(trace_context);
                let sent = rpc_request(
                    connection_pool,
                    op_id,
                    phase,
                    peer,
                    request,
                    outbound_trace_context,
                );
                let answered = match patience {
                    Some(patience) => (tokio::time::timeout(patience, sent).await)
                        .unwrap_or(Err(DhtIoError::Timeout)),
                    None => sent.await,
                };
                match answered {
                    Ok(response) => {
                        Span::current().record("otel.status_code", "OK");
                        let _ = io_tx
                            .send(DhtIo::RpcResponse {
                                op_id,
                                phase,
                                peer,
                                response,
                            })
                            .await;
                    }
                    Err(error) => {
                        let span = Span::current();
                        span.record("otel.status_code", "ERROR");
                        span.record("otel.status_description", field::display(error.to_string()));
                        let remote_info = endpoint.remote_info(peer).await.map(|info| {
                            info.addrs()
                                .map(|addr| format!("{:?} ({:?})", addr.addr(), addr.usage()))
                                .collect::<Vec<_>>()
                        });
                        warn!(
                            op_id,
                            phase = ?phase,
                            peer = %peer,
                            error = %error,
                            remote_info = ?remote_info,
                            "Outbound DHT RPC failed"
                        );
                        let _ = io_tx
                            .send(DhtIo::RpcError {
                                op_id,
                                phase,
                                peer,
                                error,
                            })
                            .await;
                    }
                }
            }
            .instrument(span),
        );
    }

    #[tracing::instrument(
        name = "dht.driver.rpc_response.dispatch",
        level = "debug",
        skip(self, response),
        fields(inbound_id, response = response_kind(&response))
    )]
    fn dispatch_rpc_response(&mut self, inbound_id: InboundId, response: DhtResponse) {
        let maybe_send = self
            .inbound_contexts
            .get_mut(&inbound_id)
            .and_then(Option::take);
        let io_tx = self.io_tx.clone();
        tokio::spawn(
            async move {
                if let Some(mut send) = maybe_send
                    && let Err(error) = write_stream_response(&mut send, &response).await
                {
                    warn!(
                        inbound_id,
                        error = %error,
                        "Failed to dispatch inbound DHT RPC response"
                    );
                }
                let _ = io_tx.send(DhtIo::InboundDropped { inbound_id }).await;
            }
            .instrument(Span::current()),
        );
    }

    #[tracing::instrument(
        name = "dht.driver.inbound_drop.dispatch",
        level = "debug",
        skip(self),
        fields(inbound_id)
    )]
    fn dispatch_drop_inbound(&mut self, inbound_id: InboundId) {
        self.inbound_contexts.remove(&inbound_id);
        self.process_io_input(DhtIo::InboundDropped { inbound_id });
        self.inbound_spans.remove(&inbound_id);
    }

    #[tracing::instrument(
        name = "dht.driver.storage_read.dispatch",
        level = "debug",
        skip(self),
        fields(op_id, stage = ?stage, key = %key, realm_id = ?realm_filter)
    )]
    fn dispatch_storage_read(
        &self,
        op_id: OpId,
        stage: StorageStage,
        key: DhtKeyId,
        realm_filter: Option<RealmId>,
        now_secs: u64,
    ) {
        let storage = self.storage.clone();
        let io_tx = self.io_tx.clone();
        self.storage_tasks.spawn(
            async move {
                let effect = Effect::Storage(StorageEffect::Read {
                    key_space: DHT_KEYSPACE,
                    key: ByteView::from(key.as_bytes().as_slice()),
                    txn_id: None,
                });

                match run_storage_io(
                    stage,
                    send_storage_effect(&storage, effect, op_id, stage, "read"),
                )
                .await
                {
                    Ok(Event::Storage(StorageEvent::ReadResult { value, .. })) => {
                        let entries = match value {
                            Some(data) => match decode_entries(&data) {
                                Ok(entries) => entries,
                                Err(error) => {
                                    warn!(op_id, stage = ?stage, key = %key, error = %error, "Failed to decode stored DHT entries");
                                    let _ = io_tx
                                        .send(DhtIo::StorageError {
                                            op_id,
                                            stage,
                                            error: DhtIoError::storage(error),
                                        })
                                        .await;
                                    return;
                                }
                            },
                            None => Vec::new(),
                        };
                        if let Err(error) = validate_entries(&key, &entries, now_secs) {
                            warn!(op_id, stage = ?stage, key = %key, error = %error, "Invalid stored DHT entries");
                            let _ = io_tx
                                .send(DhtIo::StorageError {
                                    op_id,
                                    stage,
                                    error: DhtIoError::storage(error),
                                })
                                .await;
                            return;
                        }
                        let _ = io_tx
                            .send(DhtIo::StorageReadResult {
                                op_id,
                                stage,
                                entries,
                            })
                            .await;
                    }
                    Ok(Event::Storage(StorageEvent::Error { error })) => {
                        let _ = io_tx
                            .send(DhtIo::StorageError {
                                op_id,
                                stage,
                                error: DhtIoError::storage(error),
                            })
                            .await;
                    }
                    Ok(other) => {
                        let _ = io_tx
                            .send(DhtIo::StorageError {
                                op_id,
                                stage,
                                error: DhtIoError::storage(format!(
                                    "unexpected storage read event: {other:?}"
                                )),
                            })
                            .await;
                    }
                    Err(error) => {
                        let _ = io_tx
                            .send(DhtIo::StorageError {
                                op_id,
                                stage,
                                error,
                            })
                            .await;
                    }
                }
            }
            .instrument(Span::current()),
        );
    }

    fn dispatch_storage_revision(&mut self, op_id: OpId, stage: StorageStage) {
        let request = RevisionRequest {
            op_id,
            stage,
            span: Span::current(),
        };
        let error = match self.revision_tx.try_send(request) {
            Ok(()) => return,
            Err(tokio::sync::mpsc::error::TrySendError::Full(_)) => DhtIoError::QueueFull,
            Err(tokio::sync::mpsc::error::TrySendError::Closed(_)) => DhtIoError::Shutdown,
        };
        self.process_io_input(DhtIo::StorageError {
            op_id,
            stage,
            error,
        });
    }

    #[tracing::instrument(
        name = "dht.driver.storage_merge.dispatch",
        level = "debug",
        skip(self, entries),
        fields(op_id, stage = ?stage, key = %key, entry_count = entries.len())
    )]
    fn dispatch_storage_merge(
        &self,
        op_id: OpId,
        stage: StorageStage,
        key: DhtKeyId,
        entries: Vec<StoredEntry>,
    ) {
        let storage = self.storage.clone();
        let io_tx = self.io_tx.clone();
        let clock = self.clock.clone();
        let locks = self.storage_locks.clone();
        self.storage_tasks.spawn(
            async move {
                let mutation = StorageMutation::Merge { entries };
                match run_storage_io(
                    stage,
                    mutate_storage_checked(
                        &storage,
                        op_id,
                        stage,
                        key,
                        &mutation,
                        &clock,
                        Some(&locks),
                    ),
                )
                .await
                {
                    Ok(()) => {
                        let _ = io_tx.send(DhtIo::StorageWriteResult { op_id, stage }).await;
                    }
                    Err(error) => {
                        let _ = io_tx
                            .send(DhtIo::StorageError {
                                op_id,
                                stage,
                                error,
                            })
                            .await;
                    }
                }
            }
            .instrument(Span::current()),
        );
    }

    #[tracing::instrument(
        name = "dht.driver.storage_prune.dispatch",
        level = "debug",
        skip(self),
        fields(op_id, stage = ?stage, ?index, key = %entry.key)
    )]
    fn dispatch_storage_prune(
        &self,
        op_id: OpId,
        stage: StorageStage,
        index: DeadlineIndex,
        entry: DeadlineEntry,
        now_secs: u64,
    ) {
        let storage = self.storage.clone();
        let io_tx = self.io_tx.clone();
        let clock = self.clock.clone();
        let locks = self.storage_locks.clone();
        self.storage_tasks.spawn(
            async move {
                let mutation = StorageMutation::Prune {
                    index,
                    entry,
                    now_secs,
                };
                match mutate_storage_checked(
                    &storage,
                    op_id,
                    stage,
                    entry.key,
                    &mutation,
                    &clock,
                    Some(&locks),
                )
                .await
                {
                    Ok(()) => {
                        let _ = io_tx.send(DhtIo::StorageWriteResult { op_id, stage }).await;
                    }
                    Err(error) => {
                        let _ = io_tx
                            .send(DhtIo::StorageError {
                                op_id,
                                stage,
                                error,
                            })
                            .await;
                    }
                }
            }
            .instrument(Span::current()),
        );
    }

    #[tracing::instrument(
        name = "dht.driver.storage_iter.dispatch",
        level = "debug",
        skip(self),
        fields(op_id, stage = ?stage, ?index, limit)
    )]
    fn dispatch_storage_iter(
        &self,
        op_id: OpId,
        stage: StorageStage,
        index: DeadlineIndex,
        limit: usize,
    ) {
        let storage = self.storage.clone();
        let io_tx = self.io_tx.clone();
        self.storage_tasks.spawn(
            async move {
                match iter_deadlines(&storage, op_id, stage, index, limit, None).await {
                    Ok(entries) => {
                        let _ = io_tx
                            .send(DhtIo::StorageIterResult {
                                op_id,
                                stage,
                                index,
                                entries,
                            })
                            .await;
                    }
                    Err(TransactionFailure::Failed(error)) => {
                        let _ = io_tx
                            .send(DhtIo::StorageError {
                                op_id,
                                stage,
                                error,
                            })
                            .await;
                    }
                    Err(TransactionFailure::Conflict) => {
                        let _ = io_tx
                            .send(DhtIo::StorageError {
                                op_id,
                                stage,
                                error: DhtIoError::storage("DHT deadline iteration conflicted"),
                            })
                            .await;
                    }
                }
            }
            .instrument(Span::current()),
        );
    }
}

impl std::fmt::Debug for DhtDriver {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DhtDriver")
            .field("now_tick", &self.now_tick)
            .field("pending_callers", &self.pending_callers.len())
            .field("deadlines", &self.deadlines.len())
            .field("inbound_contexts", &self.inbound_contexts.len())
            .finish()
    }
}

/// The endpoint, storage, connections, channels and shutdown token a DHT driver runs with.
#[derive(Debug)]
pub struct DriverParts {
    pub endpoint: Endpoint,
    pub storage: Arc<dyn StoragePort>,
    pub connection_pool: ConnectionPool,
    pub cmd_rx: DriverCmdReceiver,
    pub inbound_rx: InboundReceiver,
    pub shutdown: CancellationToken,
}

pub enum DriverCmd {
    Put {
        key: DhtKeyId,
        realm_id: RealmId,
        value: Vec<u8>,
        ttl: Duration,
        trace_context: Option<DistributedTraceContext>,
        reply: oneshot::Sender<CallerOutcome>,
    },
    Get {
        key: DhtKeyId,
        realm_filter: Option<RealmId>,
        options: DhtGetOptions,
        trace_context: Option<DistributedTraceContext>,
        reply: oneshot::Sender<CallerOutcome>,
    },
    Bootstrap {
        nodes: Vec<NodeId>,
        trace_context: Option<DistributedTraceContext>,
        reply: oneshot::Sender<CallerOutcome>,
    },
    RoutingTableSize {
        trace_context: Option<DistributedTraceContext>,
        reply: oneshot::Sender<CallerOutcome>,
    },
    AddPeer {
        node_id: NodeId,
    },
}

impl std::fmt::Debug for DriverCmd {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Put {
                key,
                realm_id,
                value,
                ttl,
                ..
            } => f
                .debug_struct("DriverCmd::Put")
                .field("key", key)
                .field("realm_id", realm_id)
                .field("value_len", &value.len())
                .field("ttl", ttl)
                .finish(),
            Self::Get {
                key,
                realm_filter,
                options,
                ..
            } => f
                .debug_struct("DriverCmd::Get")
                .field("key", key)
                .field("realm_filter", realm_filter)
                .field("options", options)
                .finish(),
            Self::Bootstrap { nodes, .. } => f
                .debug_struct("DriverCmd::Bootstrap")
                .field("nodes", &nodes.len())
                .finish(),
            Self::RoutingTableSize { .. } => f.debug_struct("DriverCmd::RoutingTableSize").finish(),
            Self::AddPeer { node_id } => f
                .debug_struct("DriverCmd::AddPeer")
                .field("node_id", node_id)
                .finish(),
        }
    }
}

#[derive(Debug, Clone, Copy)]
enum DriverLane {
    Command,
    Inbound,
    Io,
}

enum DriverEvent {
    Shutdown,
    Tick,
    Deadline,
    Command(DriverCmd),
    Inbound(InboundDhtStream),
    Io(DhtIo),
    Closed,
}

/// Wall-clock deadlines of the operations a caller is waiting on. The driver
/// owns them so an expired lookup is released here instead of running on after
/// its caller stopped waiting.
#[derive(Debug, Default)]
struct OpDeadlines {
    by_op: HashMap<OpId, TokioInstant>,
    order: BTreeSet<(TokioInstant, OpId)>,
    /// Lookups that another node can answer as well, so none may use up their time. Presence asks
    /// each node about itself: one that has just come back gets all the time.
    shared: HashSet<OpId>,
}

impl OpDeadlines {
    fn insert(&mut self, op_id: OpId, at: TokioInstant) {
        self.remove(op_id);
        self.by_op.insert(op_id, at);
        self.order.insert((at, op_id));
    }

    fn remove(&mut self, op_id: OpId) {
        if let Some(at) = self.by_op.remove(&op_id) {
            self.order.remove(&(at, op_id));
        }
        self.shared.remove(&op_id);
    }

    fn next(&self) -> Option<TokioInstant> {
        self.order.first().map(|(at, _)| *at)
    }

    fn expired(&mut self, now: TokioInstant) -> Vec<OpId> {
        let mut expired = Vec::new();
        while let Some((at, op_id)) = self.order.first().copied() {
            if at > now {
                break;
            }
            self.order.remove(&(at, op_id));
            self.by_op.remove(&op_id);
            self.shared.remove(&op_id);
            expired.push(op_id);
        }
        expired
    }

    fn contains(&self, op_id: OpId) -> bool {
        self.by_op.contains_key(&op_id)
    }

    /// How long one node may take for a shared lookup: half of the time left, so that a silent one
    /// does not use up the lookup that the others have answered.
    fn patience(&self, op_id: OpId, now: TokioInstant) -> Option<Duration> {
        let at = self
            .by_op
            .get(&op_id)
            .filter(|_| self.shared.contains(&op_id))?;
        Some(at.saturating_duration_since(now) / 2)
    }

    fn len(&self) -> usize {
        self.by_op.len()
    }
}

async fn next_driver_event(
    lane: DriverLane,
    shutdown: &CancellationToken,
    ticker: &mut tokio::time::Interval,
    deadline: Option<TokioInstant>,
    cmd_rx: &mut DriverCmdReceiver,
    inbound_rx: &mut InboundReceiver,
    io_rx: &mut IoReceiver,
) -> (DriverEvent, DriverLane) {
    let expiry = async move {
        match deadline {
            Some(at) => tokio::time::sleep_until(at).await,
            None => std::future::pending().await,
        }
    };
    tokio::pin!(expiry);

    match lane {
        DriverLane::Command => {
            tokio::select! {
                biased;
                _ = shutdown.cancelled() => (DriverEvent::Shutdown, lane),
                _ = &mut expiry => (DriverEvent::Deadline, lane),
                _ = ticker.tick() => (DriverEvent::Tick, lane),
                result = cmd_rx.recv() => (
                    result.map_or(DriverEvent::Closed, DriverEvent::Command),
                    DriverLane::Inbound,
                ),
                result = inbound_rx.recv() => (
                    result.map_or(DriverEvent::Closed, DriverEvent::Inbound),
                    DriverLane::Io,
                ),
                result = io_rx.recv() => (
                    result.map_or(DriverEvent::Closed, DriverEvent::Io),
                    DriverLane::Command,
                ),
            }
        }
        DriverLane::Inbound => {
            tokio::select! {
                biased;
                _ = shutdown.cancelled() => (DriverEvent::Shutdown, lane),
                _ = &mut expiry => (DriverEvent::Deadline, lane),
                _ = ticker.tick() => (DriverEvent::Tick, lane),
                result = inbound_rx.recv() => (
                    result.map_or(DriverEvent::Closed, DriverEvent::Inbound),
                    DriverLane::Io,
                ),
                result = io_rx.recv() => (
                    result.map_or(DriverEvent::Closed, DriverEvent::Io),
                    DriverLane::Command,
                ),
                result = cmd_rx.recv() => (
                    result.map_or(DriverEvent::Closed, DriverEvent::Command),
                    DriverLane::Inbound,
                ),
            }
        }
        DriverLane::Io => {
            tokio::select! {
                biased;
                _ = shutdown.cancelled() => (DriverEvent::Shutdown, lane),
                _ = &mut expiry => (DriverEvent::Deadline, lane),
                _ = ticker.tick() => (DriverEvent::Tick, lane),
                result = io_rx.recv() => (
                    result.map_or(DriverEvent::Closed, DriverEvent::Io),
                    DriverLane::Command,
                ),
                result = cmd_rx.recv() => (
                    result.map_or(DriverEvent::Closed, DriverEvent::Command),
                    DriverLane::Inbound,
                ),
                result = inbound_rx.recv() => (
                    result.map_or(DriverEvent::Closed, DriverEvent::Inbound),
                    DriverLane::Io,
                ),
            }
        }
    }
}

fn reject_driver_cmd(cmd: DriverCmd, error: DhtIoError) {
    match cmd {
        DriverCmd::Put { reply, .. }
        | DriverCmd::Get { reply, .. }
        | DriverCmd::Bootstrap { reply, .. }
        | DriverCmd::RoutingTableSize { reply, .. } => {
            let _ = reply.send(Err(error));
        }
        DriverCmd::AddPeer { .. } => {}
    }
}

fn clock_error(error: DhtClockError) -> DhtIoError {
    DhtIoError::storage(format!("DHT clock unhealthy: {error}"))
}

fn output_op_id(output: &DhtOutput) -> OpId {
    match output {
        DhtOutput::Completed { op_id, .. } | DhtOutput::Failed { op_id, .. } => *op_id,
    }
}

fn dht_effect_kind(effect: &DhtEffect) -> &'static str {
    match effect {
        DhtEffect::IoRequest(request) => io_request_kind(request),
        DhtEffect::Output(output) => dht_output_kind(output),
    }
}

fn dht_output_kind(output: &DhtOutput) -> &'static str {
    match output {
        DhtOutput::Completed { .. } => "completed",
        DhtOutput::Failed { .. } => "failed",
    }
}

fn io_request_kind(request: &DhtIoRequest) -> &'static str {
    match request {
        DhtIoRequest::RpcRequest { .. } => "rpc_request",
        DhtIoRequest::RpcResponse { .. } => "rpc_response",
        DhtIoRequest::DropInbound { .. } => "drop_inbound",
        DhtIoRequest::StorageRead { .. } => "storage_read",
        DhtIoRequest::StorageRevision { .. } => "storage_revision",
        DhtIoRequest::StorageMerge { .. } => "storage_merge",
        DhtIoRequest::StorageIter { .. } => "storage_iter",
        DhtIoRequest::StoragePrune { .. } => "storage_prune",
    }
}

fn request_op_id(request: &DhtIoRequest) -> Option<OpId> {
    match request {
        DhtIoRequest::RpcRequest { op_id, .. }
        | DhtIoRequest::StorageRead { op_id, .. }
        | DhtIoRequest::StorageRevision { op_id, .. }
        | DhtIoRequest::StorageMerge { op_id, .. }
        | DhtIoRequest::StorageIter { op_id, .. }
        | DhtIoRequest::StoragePrune { op_id, .. } => Some(*op_id),
        DhtIoRequest::RpcResponse { .. } | DhtIoRequest::DropInbound { .. } => None,
    }
}

fn request_inbound_id(request: &DhtIoRequest) -> Option<InboundId> {
    match request {
        DhtIoRequest::RpcResponse { inbound_id, .. } | DhtIoRequest::DropInbound { inbound_id } => {
            Some(*inbound_id)
        }
        DhtIoRequest::RpcRequest { .. }
        | DhtIoRequest::StorageRead { .. }
        | DhtIoRequest::StorageRevision { .. }
        | DhtIoRequest::StorageMerge { .. }
        | DhtIoRequest::StorageIter { .. }
        | DhtIoRequest::StoragePrune { .. } => None,
    }
}

fn internal_operation_kind(request: &DhtIoRequest) -> &'static str {
    match request {
        DhtIoRequest::RpcRequest { phase, .. } => match phase {
            RpcPhase::PutLookup | RpcPhase::PutStore => "put",
            RpcPhase::GetLookup => "get",
            RpcPhase::Bootstrap => "bootstrap",
            RpcPhase::EvictionPing => "eviction_ping",
            RpcPhase::MaintenancePing => "maintenance_ping",
        },
        DhtIoRequest::StorageRead { stage, .. }
        | DhtIoRequest::StorageRevision { stage, .. }
        | DhtIoRequest::StorageMerge { stage, .. }
        | DhtIoRequest::StorageIter { stage, .. }
        | DhtIoRequest::StoragePrune { stage, .. } => match stage {
            StorageStage::PutRevision
            | StorageStage::PutLocalRead
            | StorageStage::PutLocalMerge => "put",
            StorageStage::GetLocalRead | StorageStage::GetRemoteMerge => "get",
            StorageStage::InboundGetRead => "inbound_get",
            StorageStage::InboundPutRead | StorageStage::InboundPutMerge => "inbound_put",
            StorageStage::CleanupActiveIter
            | StorageStage::CleanupFloorIter
            | StorageStage::CleanupActivePrune
            | StorageStage::CleanupFloorPrune => "cleanup",
        },
        DhtIoRequest::RpcResponse { .. } | DhtIoRequest::DropInbound { .. } => "inbound",
    }
}

#[cfg(test)]
#[path = "driver_tests.rs"]
mod tests;
