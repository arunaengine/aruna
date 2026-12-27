//! Handles inbound sync traffic and applies reconciled documents and replication requests.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::BTreeSet;
use std::sync::{Arc, Mutex, MutexGuard, Weak};
use std::time::{Duration, Instant};

use crate::apply_queue::{ApplyQueue, NextPass, PassEnd};
use crate::peer_frames::{PeerLimits, PeerRead, read_peer, write_peer};
use aruna_api::monitoring::Readiness;
use aruna_blob::blob::inbound::{InboundError, refuse_stream};
use aruna_clock::unix_timestamp_millis;
use aruna_core::alpn::Alpn;
use aruna_core::document::{AppliedStep, DocumentEvictedDocument, DocumentTarget};
use aruna_core::document_apply::ApplyError;
use aruna_core::document_apply::reconcile::ReconcileTopicsOperation;
use aruna_core::effects::Effect;
use aruna_core::errors::StorageError;
use aruna_core::events::Event;
use aruna_core::handle::Handle;
use aruna_core::id::NodeId;
use aruna_core::metadata::protocol::INBOUND_FRAME_BYTES;
use aruna_core::structs::execution::job::input::RoCrateLimits;
use aruna_core::structs::identity::features::Feature;
use aruna_core::structs::identity::realm::RealmId;
use aruna_core::task::{TaskEffect, TaskEvent, TaskKey};
use aruna_core::telemetry::{QUEUE_LAG_INTERVAL, duration_ms, record_elapsed_ms};
use aruna_ops_data::metadata::deletion_guard::PruneGraphsOperation;
use aruna_ops_data::replication::catch_up::WakeBootstrapOperation;
use aruna_ops_data::replication::incoming::stream::{
    BaoAdmission, BaoAdmissionOperation, BaoPeerStream, ServeBaoOperation,
};
use aruna_ops_data::s3::summary_refresh::RefreshUsageOperation;
use aruna_ops_identity::onboarding::retire_removed::RetireRemovedOperation;
use aruna_ops_identity::placement::process_placements::PlacementReconcileOutcome;
use aruna_ops_identity::placement::process_placements::ReconcilePlacementsOperation;
use aruna_ops_identity::sync::evicted::ReemitEvictedOperation;
use aruna_ops_identity::sync::shard_placement::schedule_placement_deadline;
use aruna_ops_work::node::applied_drain::SettleAppliedOperation;
use aruna_ops_work::node::peer_metadata::{MetadataNode, metadata_needs};
use aruna_ops_work::notifications::email::RefreshMailOperation;
use aruna_ops_work::notifications::watch::interest::RefreshInterestOperation;
use aruna_ops_work::triggers::{PeerAnswer, PeerInput, PeerRequest, peer_operation};
use aruna_p2p::InboundEventHandler;
use aruna_p2p::streams::BiStream;
use aruna_runner::driver::{DriverContext, drive, drive_retry_until, node_routing};
use aruna_runner::jobs::runtime::JobsRuntime;
use aruna_scheduler::shutdown::Shutdown;
use async_trait::async_trait;
use futures_util::future::BoxFuture;
use tokio::sync::{Notify, Semaphore};
use tokio::time::sleep;
use tracing::{Instrument, Span, debug, error, field, info, info_span, trace, warn};
use ulid::Ulid;

/// Peer audit pages this node serves at once.
const AUDIT_INBOUND_LIMIT: usize = 16;
const SYNC_MAINTENANCE_INTERVAL: Duration = Duration::from_secs(60);
const MAINTENANCE_JITTER_SECS: u64 = 15;

const INBOUND_BAO_TIMEOUT: Duration = Duration::from_secs(5);
/// Joins the checks of realm config changes that arrive shortly after another.
const PLACEMENT_CHECK_AFTER: Duration = Duration::from_secs(5);

/// Installs the node's peer handler; `disabled` are the features its operator turned off.
pub fn initialize_net_holder(
    context: Arc<DriverContext>,
    rocrate_limits: RoCrateLimits,
    disabled: BTreeSet<Feature>,
    jobs_runtime: Arc<JobsRuntime>,
    shutdown: &Shutdown,
) {
    let readiness = Readiness::new();
    initialize_held_holder(
        context,
        rocrate_limits,
        disabled,
        jobs_runtime,
        shutdown,
        readiness,
    );
}

/// Installs the same handler, which refuses other requests than the exchange of changes while
/// `readiness` waits after a restore.
pub fn initialize_held_holder(
    context: Arc<DriverContext>,
    rocrate_limits: RoCrateLimits,
    disabled: BTreeSet<Feature>,
    jobs_runtime: Arc<JobsRuntime>,
    shutdown: &Shutdown,
    readiness: Readiness,
) {
    install_inbound_handler(
        context,
        rocrate_limits,
        disabled,
        jobs_runtime,
        shutdown,
        readiness,
    );
}

/// Installs a handler under fixture-owned lifecycle owners; bind the fixture
/// and call [`IncomingFixture::stop`] to deregister and drain before dropping
/// test storage. Startup uses [`initialize_net_holder`] with the node owners.
#[must_use = "dropping the fixture deregisters its handler"]
pub fn initialize_incoming_fixture(context: Arc<DriverContext>) -> Option<IncomingFixture> {
    let net_handle = context.net_handle.clone()?;
    let shutdown = Shutdown::new();
    let jobs_runtime = JobsRuntime::new();
    let handler = install_inbound_handler(
        context,
        RoCrateLimits::default(),
        BTreeSet::new(),
        jobs_runtime.clone(),
        &shutdown,
        Readiness::new(),
    )?;
    Some(IncomingFixture {
        shutdown,
        jobs_runtime,
        net_handle,
        handler: Arc::downgrade(&handler),
    })
}

/// Lifecycle owner for a test-installed inbound handler: it holds the job
/// runtime and shutdown the handler runs under, so cleanup can deregister the
/// handler and drain its maintenance children before storage closes.
pub struct IncomingFixture {
    shutdown: Shutdown,
    jobs_runtime: Arc<JobsRuntime>,
    net_handle: aruna_p2p::NetHandle,
    handler: Weak<OperationsInboundHandler>,
}

impl IncomingFixture {
    /// Returns the job runtime the installed handler was given.
    pub fn jobs_runtime(&self) -> Arc<JobsRuntime> {
        self.jobs_runtime.clone()
    }

    /// Returns the shutdown tracking the handler's background children.
    pub fn shutdown(&self) -> &Shutdown {
        &self.shutdown
    }

    /// Whether the handler is still registered on its net handle.
    pub fn installed(&self) -> bool {
        self.handler.strong_count() > 0
    }

    /// Deregisters the handler, stops job admission, and drains the tracked
    /// children; reports whether every child stopped within `timeout`.
    pub async fn stop(&self, timeout: Duration) -> bool {
        self.net_handle.clear_inbound_handler();
        self.jobs_runtime.close_admission();
        self.shutdown.drain(timeout).await
    }
}

/// A fixture dropped without `stop` still deregisters its handler: the handler holds the context
/// that holds the net handle, so a registered one keeps both and their sync folder alive.
impl Drop for IncomingFixture {
    fn drop(&mut self) {
        if self.installed() {
            self.net_handle.clear_inbound_handler();
        }
    }
}

/// Hands the follow-ups the applies stored to the applied drain, which owns them. A pass whose
/// follow-ups the drain's timer did not take fails, so it runs again and arms it then.
async fn settle_followups(context: &DriverContext) -> bool {
    match drive(SettleAppliedOperation::handing_over(), context).await {
        Ok(settled) => settled,
        Err(error) => {
            warn!(%error, "Queued follow-ups of a document sync were not settled");
            false
        }
    }
}

#[derive(Debug)]
struct OperationsInboundHandler {
    context: Arc<DriverContext>,
    document_sync_reconcile: Arc<DocumentReconcileCoalescer>,
    rocrate_limits: RoCrateLimits,
    /// The features this node's operator turned off, which forwarded admissions honor too.
    disabled: BTreeSet<Feature>,
    /// The payload bytes of the metadata requests in flight on this node, and the peer audit
    /// pages it serves at once; one more audit page answers unavailable.
    limits: PeerLimits,
    jobs_runtime: Arc<JobsRuntime>,
    readiness: Readiness,
}

impl OperationsInboundHandler {
    /// Serves one peer request through the operation the trigger table names for it: reads the
    /// request in its protocol's framing, drives the operation once and writes its answer.
    #[tracing::instrument(
        name = "peer.incoming.stream",
        level = "debug",
        skip(self, stream),
        fields(
            peer = %peer,
            alpn = ?alpn,
            request = field::Empty,
            response = field::Empty,
            read_ms = field::Empty,
            process_ms = field::Empty,
            drain_ms = field::Empty,
            write_ms = field::Empty,
            elapsed_ms = field::Empty,
        )
    )]
    async fn serve_peer(&self, alpn: Alpn, mut stream: BiStream, peer: NodeId) {
        let context = self.context.as_ref();
        let Some(net_handle) = context.net_handle.as_ref() else {
            debug!(peer = %peer, "Dropping inbound peer stream without net handle");
            return;
        };
        if alpn == Alpn::Metadata && context.graph_handle.is_none() {
            warn!(peer = %peer, "Dropping inbound metadata stream without metadata store");
            return;
        }
        let total_started = Instant::now();
        let Some(PeerRead {
            request,
            slot: _slot,
            metadata: held,
        }) = read_peer(alpn, &mut stream, peer, net_handle, &self.limits).await
        else {
            return;
        };
        let span = Span::current();
        record_elapsed_ms(&span, "read_ms", total_started);
        let process_started = Instant::now();
        let input = PeerInput {
            alpn,
            peer,
            local_node: net_handle.node_id(),
            local_realm: *net_handle.realm_id(),
            now_ms: unix_timestamp_millis(),
            metadata: self.metadata_node(&request),
            request,
        };
        let answer = match peer_operation(&input) {
            Some(operation) => match operation.deadline() {
                Some(limit) => {
                    let build = || operation.clone();
                    let deadline = tokio::time::Instant::now() + limit;
                    drive_retry_until(build, context, peer.as_bytes(), deadline).await
                }
                None => drive(operation, context).await,
            },
            // A request no operation answers gets no answer of its own; its protocol refuses it.
            None => Ok(PeerAnswer::Kept),
        };
        let answer = answer.or_else(|failure| match PeerAnswer::unavailable(alpn, &failure) {
            Some(unavailable) => {
                warn!(peer = %peer, error = %failure, "Peer request broke off; answering unavailable");
                Ok(unavailable)
            }
            None => Err(failure),
        });
        // The attempts a cancel reached run here, so the runtime signals them.
        if let Ok(PeerAnswer::Job(job)) = &answer {
            for job_id in &job.running {
                self.jobs_runtime.request_cancel(*job_id);
            }
        }
        record_elapsed_ms(&span, "process_ms", process_started);
        let audit = held.as_ref().and_then(|held| held.audit);
        write_peer(&input, stream, answer, audit).await;
        record_elapsed_ms(&span, "elapsed_ms", total_started);
    }

    /// What this node offers a metadata request, read only as far as the request needs it.
    fn metadata_node(&self, request: &PeerRequest) -> MetadataNode {
        let PeerRequest::Metadata { message, .. } = request else {
            return MetadataNode::default();
        };
        let needs = metadata_needs(message);
        let context = self.context.as_ref();
        MetadataNode {
            graph: context.graph_handle.is_some(),
            indexed: context.storage_handle.range_indexes().is_some(),
            metadata_bytes: self.rocrate_limits.metadata_bytes,
            here: needs.view.then(|| context.here()),
            routing: needs.view.then(|| node_routing(context)),
            limits: if needs.launch {
                context.compute_limits()
            } else {
                Default::default()
            },
            heartbeats: if needs.heartbeats {
                context.fresh_heartbeats()
            } else {
                Default::default()
            },
            execution_id: if needs.launch {
                Ulid::generate()
            } else {
                Ulid::nil()
            },
            disabled: self.disabled.clone(),
        }
    }

    fn new(
        context: Arc<DriverContext>,
        rocrate_limits: RoCrateLimits,
        disabled: BTreeSet<Feature>,
        jobs_runtime: Arc<JobsRuntime>,
        shutdown: Shutdown,
        readiness: Readiness,
    ) -> Self {
        let document_sync_reconcile = Arc::new(DocumentReconcileCoalescer::new(shutdown.clone()));
        spawn_queue_gauge(Arc::downgrade(&document_sync_reconcile), &shutdown);
        Self {
            context,
            document_sync_reconcile,
            rocrate_limits,
            disabled,
            limits: PeerLimits {
                frame_budget: Arc::new(Semaphore::new(INBOUND_FRAME_BYTES)),
                audit_slots: Arc::new(Semaphore::new(AUDIT_INBOUND_LIMIT)),
            },
            jobs_runtime,
            readiness,
        }
    }

    /// Reconciles the topics an admitted document sync stream touched; refusals
    /// fall back to the coalesced reconcile without panicking the peer.
    async fn accept_document_sync(&self, stream: BiStream, node_id: NodeId) {
        let Some(net_handle) = self.context.net_handle.clone() else {
            warn!(peer = %node_id, "Dropping inbound document sync stream without net handle");
            return;
        };
        match net_handle.handle_sync_stream(stream, node_id).await {
            Ok(touched_topics) => {
                self.document_sync_reconcile
                    .trigger(self.context.clone(), touched_topics);
            }
            Err(err) if err.is_admission_rejection() => {
                // Refused before any document was applied, so no partial
                // local state exists; dropping avoids an all-topic reconcile.
                debug!(peer = %node_id, error = ?err, "Dropped inbound document sync stream at admission");
            }
            Err(err) => {
                error!(error = ?err, "Failed to process inbound document sync stream");
                self.document_sync_reconcile
                    .trigger_all(self.context.clone());
            }
        }
    }
}

#[async_trait]
impl InboundEventHandler for OperationsInboundHandler {
    #[tracing::instrument(
        name = "operations.inbound.stream",
        level = "debug",
        skip(self, stream),
        fields(peer = %node_id, alpn = ?alpn)
    )]
    async fn handle_incoming_stream(&self, alpn: Alpn, stream: BiStream, node_id: NodeId) {
        let span = info_span!("net.incoming_stream", peer = %node_id, alpn = ?alpn);

        async move {
            trace!(event = "stream.received", peer = %node_id, alpn = ?alpn, "Received inbound stream");
            // A restored node that waits answers only what lets it and the others catch up.
            let exchange = matches!(alpn, Alpn::DocumentSync | Alpn::Shard | Alpn::Heartbeat);
            if self.readiness.is_waiting() && !exchange {
                debug!(peer = %node_id, alpn = ?alpn, "Refusing a request until this node caught up");
                return;
            }
            // Debug poll frames reserve stack for every branch at once, so each
            // protocol branch is boxed to keep only the active one on the stack.
            let serve: BoxFuture<'_, ()> = match alpn {
                Alpn::Bao => Box::pin(async move {
                    let limits = &self.rocrate_limits;
                    handle_bao_stream(self.context.as_ref(), limits, stream, node_id).await;
                }),
                Alpn::DocumentSync => Box::pin(async move {
                    self.accept_document_sync(stream, node_id).await;
                }),
                Alpn::Metadata
                | Alpn::Notification
                | Alpn::Shard
                | Alpn::Heartbeat
                | Alpn::JobControl
                | Alpn::NativeReference => Box::pin(self.serve_peer(alpn, stream, node_id)),
                Alpn::Dht => {
                    warn!(peer = %node_id, "Ignoring inbound stream for non-stream ALPN");
                    return;
                }
            };
            serve.await;
        }
        .instrument(span)
        .await;
    }

    async fn handle_evicted_documents(&self, documents: Vec<DocumentEvictedDocument>) -> bool {
        reemit_evicted_documents(self.context.as_ref(), documents).await
    }

    async fn handle_fetched_topics(&self, topics: Vec<irokle::TopicId>) {
        self.document_sync_reconcile
            .trigger(self.context.clone(), topics);
    }
}

// Coalesces concurrent inbound reconcile triggers: one run in flight, all
// further triggers fold their topic sets into the queue it takes them from.
#[derive(Debug, Default)]
struct DocumentReconcileCoalescer {
    queue: Mutex<ApplyQueue>,
    /// Wakes the loop while it only waits for a failed topic.
    triggered: Notify,
    shutdown: Shutdown,
}

impl DocumentReconcileCoalescer {
    fn new(shutdown: Shutdown) -> Self {
        Self {
            shutdown,
            ..Self::default()
        }
    }

    fn queue(&self) -> MutexGuard<'_, ApplyQueue> {
        self.queue.lock().unwrap_or_else(|lock| lock.into_inner())
    }

    fn trigger(self: &Arc<Self>, context: Arc<DriverContext>, topics: Vec<irokle::TopicId>) {
        // Reconcile runs write metadata and storage: none may start once
        // shutdown has begun draining.
        if self.shutdown.is_triggered() {
            return;
        }
        if !self.queue().add(topics, Instant::now()) {
            self.triggered.notify_one();
            return;
        }
        let coalescer = self.clone();
        self.shutdown.spawn(async move {
            loop {
                if coalescer.shutdown.is_triggered() {
                    coalescer.queue().clear();
                }
                let next = coalescer.queue().next(Instant::now());
                match next {
                    NextPass::Run(topics) => {
                        let search = coalescer.queue().searches(&topics);
                        let end = reconcile_inbound_topics(&context, topics.clone(), search).await;
                        coalescer.queue().finished(topics, end, Instant::now());
                    }
                    NextPass::Wait(pause) => tokio::select! {
                        _ = sleep(pause) => {}
                        _ = coalescer.triggered.notified() => {}
                        _ = coalescer.shutdown.cancelled() => {}
                    },
                    NextPass::Idle => return,
                }
            }
        });
    }

    fn trigger_all(self: &Arc<Self>, context: Arc<DriverContext>) {
        let Some(net_handle) = context.net_handle.as_ref() else {
            return;
        };
        let Ok(topics) = net_handle.document_sync_node().list_topics() else {
            return;
        };
        self.trigger(
            context,
            topics.into_iter().map(|topic| topic.topic_id).collect(),
        );
    }

    fn lag_snapshot(&self) -> (usize, bool, u64) {
        let (depth, running, age) = self.queue().lag(Instant::now());
        (depth, running, duration_ms(age))
    }
}

fn install_inbound_handler(
    context: Arc<DriverContext>,
    rocrate_limits: RoCrateLimits,
    disabled: BTreeSet<Feature>,
    jobs_runtime: Arc<JobsRuntime>,
    shutdown: &Shutdown,
    readiness: Readiness,
) -> Option<Arc<OperationsInboundHandler>> {
    let Some(net_handle) = context.net_handle.clone() else {
        warn!("Cannot initialize inbound handling without net handle");
        return None;
    };
    let has_metadata = context.graph_handle.is_some();
    let inbound_handler = Arc::new(OperationsInboundHandler::new(
        context.clone(),
        rocrate_limits,
        disabled,
        jobs_runtime,
        shutdown.clone(),
        readiness,
    ));

    net_handle.set_inbound_handler(inbound_handler.clone());
    if has_metadata {
        schedule_sync_maintenance(
            context,
            Arc::downgrade(&inbound_handler.document_sync_reconcile),
            shutdown,
        );
    }
    Some(inbound_handler)
}

// Emits a `queue.lag` line every tick while the coalescer holds queued topics
// or a reconcile run is in flight, plus one final line once it drains.
fn spawn_queue_gauge(coalescer: Weak<DocumentReconcileCoalescer>, shutdown: &Shutdown) {
    if tokio::runtime::Handle::try_current().is_err() {
        return;
    }
    let cancelled = shutdown.token();
    shutdown.spawn(async move {
        let mut was_active = false;
        loop {
            tokio::select! {
                _ = cancelled.cancelled() => return,
                _ = sleep(QUEUE_LAG_INTERVAL) => {}
            }
            let Some(coalescer) = coalescer.upgrade() else {
                return;
            };
            let (depth, running, oldest_age_ms) = coalescer.lag_snapshot();
            let active = depth > 0 || running;
            if active || was_active {
                info!(
                    event = "queue.lag",
                    queue = "reconcile_coalesce",
                    depth,
                    running,
                    oldest_age_ms,
                    "Inbound reconcile coalescing queue lag"
                );
            }
            was_active = active;
        }
    });
}

/// Runs one bounded pass and tells what it left and what failed. With `search` it also releases the
/// waiting admin events that are ready.
async fn reconcile_inbound_topics(
    context: &Arc<DriverContext>,
    topics: Vec<irokle::TopicId>,
    search: bool,
) -> PassEnd {
    let Some(net_handle) = context.net_handle.clone() else {
        return PassEnd::Applied {
            left: Vec::new(),
            failed: BTreeSet::new(),
        };
    };
    let first = topics.first().copied();
    let run_started = Instant::now();
    let topic_count = topics.len();
    // Each apply stores its metadata follow-up in its own transaction, so a cleanup refused
    // after the cursor moved is never lost; the applied drain owns it from there.
    let reconcile = ReconcileTopicsOperation::new(*net_handle.realm_id(), topics)
        .reloading_peers()
        .queuing_followups(net_handle.node_id(), AppliedStep::Metadata)
        .searching(search)
        .bounded();
    let targets = match drive(reconcile, context).await {
        Ok(targets) => targets,
        Err(err) => {
            error!(error = ?err, "Failed to reconcile inbound document sync topics");
            return match err {
                ApplyError::Storage(StorageError::TransactionConflict) => PassEnd::Conflict,
                ApplyError::Storage(_) => PassEnd::Broken,
                _ => PassEnd::Lost,
            };
        }
    };
    let reconcile_elapsed = run_started.elapsed();
    let applied = targets.applied();
    debug!(applied, "Reconciled inbound document sync events");
    // A failed event holds back its own topic only; the rest was applied and is followed up.
    if let Some(error) = &targets.failed {
        error!(%error, "An inbound document sync topic failed");
    }
    let end = |settled: bool| {
        let mut failed = targets.failed_topics.clone();
        // Another pass arms the timer that did not take the follow-ups.
        failed.extend(first.filter(|_| !settled));
        PassEnd::Applied {
            left: targets.left.clone(),
            failed,
        }
    };
    if applied == 0 {
        // A pass that applied nothing still hands on work an earlier pass could not.
        return end(settle_followups(context).await);
    }
    let dashboard_changed = targets
        .targets
        .iter()
        .any(DocumentTarget::changes_dashboard);
    let realm_config_changed = targets
        .targets
        .iter()
        .any(|target| matches!(target, DocumentTarget::RealmConfig { .. }));
    if realm_config_changed {
        // Transition-free: a heavy transition step here would stall document
        // application; the reconcile arms the SyncPlacements timer instead.
        drive(
            ReconcilePlacementsOperation::new(*net_handle.realm_id(), net_handle.node_id(), false),
            context,
        )
        .await
        .unwrap_or_else(|_| PlacementReconcileOutcome::storage_failure());
        let (realm_id, node_id) = (*net_handle.realm_id(), net_handle.node_id());
        // The change can be one of this node's own location or labels, which its copies follow.
        let check = schedule_placement_deadline(realm_id, node_id, PLACEMENT_CHECK_AFTER);
        if let Some(tasks) = &context.task_handle
            && let Event::Task(TaskEvent::Error { message, .. }) = tasks.send_effect(check).await
        {
            warn!(%message, "The check of this node's own placement was not planned");
        }
        // A node change can move an inbox holder; sweep local inboxes right away.
        let sweep = Effect::Task(TaskEffect::ShortenTimer {
            key: TaskKey::MoveInboxes,
            after: Duration::ZERO,
        });
        if let Some(tasks) = &context.task_handle
            && let Event::Task(TaskEvent::Error { message, .. }) = tasks.send_effect(sweep).await
        {
            warn!(%message, "The sweep of moved inboxes was not planned");
        }
        let soon =
            aruna_ops_work::federation::publish::PublishSoonOperation::new(realm_id, node_id);
        if let Err(error) = drive(soon, context).await {
            warn!(%error, "Registry publication was not moved up");
        }
        // A removed node must not finish an enrollment here with a secret it claimed before.
        if let Err(error) = drive(RetireRemovedOperation::new(realm_id), context).await {
            warn!(%error, "Secrets of removed nodes were not retired");
        }
    }
    let (node_id, realm_id) = (net_handle.node_id(), Some(*net_handle.realm_id()));
    let refresh = RefreshUsageOperation::new(node_id, realm_id, &targets.targets, Ulid::generate());
    if let Err(error) = drive(refresh, context).await {
        warn!(%error, "Realm usage refresh stopped after a document sync");
    }
    if let Err(error) = drive(RefreshMailOperation::applied(&targets.targets), context).await {
        warn!(%error, "Mail settings refresh stopped after a document sync");
    }
    // An installed record may name a member this node bootstraps.
    drive(WakeBootstrapOperation::default(), context).await.ok();
    let refresh = RefreshInterestOperation::new(&targets.targets, *net_handle.realm_id());
    if let Err(error) = drive(refresh, context).await {
        warn!(%error, "Watch interest refresh stopped after a document sync");
    }
    let settled = settle_followups(context).await;
    info!(
        event = "pipeline.reconcile.summary",
        topics = topic_count,
        left = targets.left.len(),
        applied,
        reconcile_ms = duration_ms(reconcile_elapsed),
        total_ms = duration_ms(run_started.elapsed()),
        "Inbound document sync reconcile summary"
    );
    if dashboard_changed {
        context.notify_dashboard_change();
    }
    end(settled)
}

/// The bao plane input: admits the peer, registers the stream, reads its first frame within
/// bounds and hands the frame to its operation.
async fn handle_bao_stream(
    context: &DriverContext,
    rocrate_limits: &RoCrateLimits,
    stream: BiStream,
    node_id: NodeId,
) {
    let Some(blob_handle) = context.blob_handle.clone() else {
        error!("Cannot handle incoming bao stream without blob handle");
        return;
    };
    let Some(net_handle) = context.net_handle.clone() else {
        error!(peer = %node_id, "Cannot handle incoming bao stream without net handle");
        return;
    };
    let realm_id = *net_handle.realm_id();
    let local_node = net_handle.node_id();
    // Only an authenticated sync-eligible realm peer may open the blob replication plane.
    let Some(admission) = bao_admission(context, realm_id, local_node, node_id).await else {
        warn!(peer = %node_id, "Rejecting bao stream from non-sync-eligible peer");
        refuse_stream(stream);
        return;
    };
    let stream_id = match blob_handle
        .accept_stream(node_id, stream, INBOUND_BAO_TIMEOUT)
        .await
    {
        Ok(stream_id) => stream_id,
        Err(InboundError::TimedOut) => {
            warn!(peer = %node_id, "Timed out registering inbound bao stream");
            return;
        }
        Err(err) => {
            error!(peer = %node_id, error = ?err, "Failed to register inbound bao stream");
            return;
        }
    };
    let payload = match blob_handle
        .first_frame(stream_id, INBOUND_BAO_TIMEOUT)
        .await
    {
        Ok(payload) => payload,
        Err(InboundError::TimedOut) => {
            warn!(peer = %node_id, stream_id = %stream_id, "Timed out reading inbound bao control message");
            blob_handle.close_stream(stream_id).await;
            return;
        }
        Err(InboundError::Blob(err)) => {
            error!(error = ?err, "Failed to read initial inbound bao payload");
            blob_handle.close_stream(stream_id).await;
            return;
        }
        Err(InboundError::Unexpected(event)) => {
            error!(event, "Unexpected first event for inbound bao stream");
            blob_handle.close_stream(stream_id).await;
            return;
        }
    };
    let peer_stream = BaoPeerStream {
        realm_id,
        local_node,
        peer: node_id,
        stream_id,
    };
    let routing = node_routing(context);
    let serve = ServeBaoOperation::new(peer_stream, admission, payload, routing, rocrate_limits);
    if let Err(error) = drive(serve, context).await {
        error!(peer = %node_id, stream_id = %stream_id, error = ?error, "Failed to answer inbound bao stream");
        blob_handle.close_stream(stream_id).await;
    }
}

/// Bounded admission read: a slow store read must not hold the stream open.
async fn bao_admission(
    context: &DriverContext,
    realm_id: RealmId,
    local: NodeId,
    peer: NodeId,
) -> Option<BaoAdmission> {
    let admission = BaoAdmissionOperation::new(realm_id, local, peer);
    tokio::time::timeout(INBOUND_BAO_TIMEOUT, drive(admission, context))
        .await
        .ok()?
        .ok()
        .flatten()
}

/// Re-enqueues payloads from a genesis tie-break eviction as outbox records replaying
/// onto the winning chain; the evicted event id makes this idempotent, and no genesis
/// is minted. Returns whether every record is durable; otherwise the journal is kept.
async fn reemit_evicted_documents(
    context: &DriverContext,
    documents: Vec<DocumentEvictedDocument>,
) -> bool {
    let Some(net_handle) = context.net_handle.as_ref() else {
        warn!(task_id = ?TaskKey::DrainSyncOutbox, "Cannot re-emit evicted documents without net handle");
        return false;
    };
    let operation = ReemitEvictedOperation::new(net_handle.node_id(), documents);
    let outcome = match drive(operation, context).await {
        Ok(outcome) => outcome,
        Err(error) => {
            warn!(task_id = ?TaskKey::DrainSyncOutbox, error = %error, "Failed to re-emit evicted documents");
            return false;
        }
    };
    if outcome.written > 0 {
        info!(
            count = outcome.written,
            "Re-emitted evicted documents to the sync outbox"
        );
    }
    outcome.complete
}

fn schedule_sync_maintenance(
    context: Arc<DriverContext>,
    coalescer: Weak<DocumentReconcileCoalescer>,
    shutdown: &Shutdown,
) {
    let jitter =
        Duration::from_secs(aruna_clock::unix_timestamp_millis() % MAINTENANCE_JITTER_SECS);
    // This loop writes the metadata store, so it has to stop before the
    // shutdown flushes it.
    let cancelled = shutdown.token();
    shutdown.spawn(async move {
        let mut cycle = 0usize;
        loop {
            tokio::select! {
                _ = cancelled.cancelled() => return,
                _ = sleep(SYNC_MAINTENANCE_INTERVAL + jitter) => {}
            }
            let Some(coalescer) = coalescer.upgrade() else {
                return;
            };
            if let Some(net_handle) = &context.net_handle {
                net_handle.restart_scans();
            }
            // Whatever kept a waiting admin event that is ready, the next pass releases it.
            coalescer.queue().search();
            coalescer.trigger_all(context.clone());
            cycle = cycle.saturating_add(1);
            run_maintenance(&context, "periodic", cycle).await;
        }
    });
}

/// Reconciles the metadata store with document sync and prunes deleted graphs.
async fn run_maintenance(context: &DriverContext, source: &'static str, attempt: usize) {
    let Some(graph) = context.graph_handle.as_ref() else {
        return;
    };
    if let Err(error) = graph.reconcile().await {
        warn!(
            source,
            attempt,
            error = ?error,
            "Metadata document sync reconciliation failed"
        );
    }
    match drive(PruneGraphsOperation::new(), context).await {
        Ok(pruned) if pruned > 0 => {
            debug!(source, attempt, pruned, "Metadata graph prune completed")
        }
        Ok(_) => {}
        Err(error) => warn!(
            source,
            attempt,
            error = ?error,
            "Metadata graph prune failed"
        ),
    }
}

#[cfg(test)]
#[path = "sync_traffic_tests.rs"]
mod tests;
