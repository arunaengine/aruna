//! Drives the coordinator session of one workflow run job: frames go to the run's operations in
//! order, host calls run side by side, and cancellation or shutdown ends the session.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};

use aruna_clock::unix_timestamp_millis;
use aruna_core::id::NodeId;
use aruna_core::jobs::JobRunOutcome;
use aruna_core::stream::{BackendStream, ByteStream};
use aruna_core::structs::execution::job::local::JobError;
use aruna_core::structs::execution::workflow_run::{WorkflowRunRecord, WorkflowRunSpec};
use aruna_core::structs::identity::realm::RealmId;
use aruna_ops_work::jobs::lifecycle::submit_external::IngressNode;
use aruna_ops_work::jobs::node_inputs::ingress_node;
use aruna_ops_work::workflows::runs::data::{Target, WriteBody, WriteObjectOperation, bytes_of};
use aruna_ops_work::workflows::runs::recover::{
    InterruptRunOperation, Interrupted, interrupt_outcome,
};
use aruna_ops_work::workflows::runs::replica::ReplicateLogOperation;
use aruna_ops_work::workflows::runs::run::{
    AnswerCallOperation, ApplyEventOperation, CANCEL_GRACE, CallNode, Chunk, FinalizeRunOperation,
    FinishRunOperation, Inbound, OpenUploadOperation, PrepareRunOperation, REPLICATE_EVERY,
    SessionOperation, Stops, Uploads, call_failure, claim_digest, finish_outcome, inbound,
    prepared_outcome, session_name, upload_id,
};
use aruna_runner::driver::{DriverContext, drive, drive_owned, node_routing};
use aruna_runner::jobs::context::JobContext;
use aruna_workflow_contract::ContractError;
use aruna_workflow_contract::host::HostRpcResult;
use aruna_workflow_contract::message::{CoordinatorToHost, HostToCoordinator, RunFinishedPayload};
use futures_util::StreamExt;
use tokio::sync::{Mutex, mpsc};
use tokio::task::JoinSet;
use tokio_util::sync::CancellationToken;
use tokio_util::task::AbortOnDropHandle;
use tracing::warn;
use ulid::Ulid;

/// Frames read ahead of the session loop.
const FRAME_QUEUE: usize = 64;
/// Chunks queued per open upload before backpressure rejects pipelined bursts.
const UPLOAD_QUEUE: usize = 4;
/// Chunks buffered between the forwarder and the blob writer.
const STREAM_BUFFER: usize = 1;

/// Runs one attempt of `spec`'s run on this node until the run ends, the job is cancelled or
/// the node shuts down.
pub(crate) async fn run_workflow(ctx: &JobContext, spec: &WorkflowRunSpec) -> JobRunOutcome {
    let claim = claim_digest(ctx.claim_token);
    let prepare = PrepareRunOperation::new(spec, ctx.owner_node_id, claim);
    let prepared = tokio::select! {
        biased;
        () = ctx.shutdown.cancelled() => return JobRunOutcome::Interrupted,
        prepared = drive(prepare, &ctx.driver) => prepared,
    };
    let gate = Arc::new(Mutex::new(()));
    let (outcome, reported) = match prepared {
        Ok(prepared) => match prepared_outcome(spec.run_id, prepared) {
            Ok(record) => Session::new(ctx, spec, record, gate.clone()).run().await,
            Err(outcome) => (outcome, false),
        },
        // The run waits for the next attempt, or becomes unknown on the last one.
        Err(error) => {
            let reason = error.to_string();
            let outcome = Session::interrupt(ctx, spec.run_id, None, reason).await;
            (outcome, false)
        }
    };
    if !matches!(
        outcome,
        JobRunOutcome::Interrupted | JobRunOutcome::DeferredFor(..)
    ) {
        let _guard = gate.lock().await;
        let local = (ctx.owner_node_id, spec.realm_id);
        // The job settles only once every holder has the final copy or the run's delivery row.
        let mut finalize = FinalizeRunOperation::new(spec.run_id, local);
        if !reported {
            finalize = finalize.stops(Stops::All);
        }
        if let Err(error) = drive(finalize, &ctx.driver).await {
            return JobRunOutcome::Failed(JobError::retryable(error.to_string()));
        }
    }
    outcome
}

/// Sends the run and its log pages from the last sent page on to the holders of the run
/// group's records, so another node can resume the run while this one is unreachable.
async fn replicate(
    driver: Arc<DriverContext>,
    run_id: Ulid,
    local: (NodeId, RealmId),
    sent: Arc<AtomicU32>,
) {
    let send = ReplicateLogOperation::new(run_id, local, sent.load(Ordering::Relaxed));
    match drive(send, &driver).await {
        Ok(report) => sent.store(report.next_page, Ordering::Relaxed),
        Err(error) => warn!(%error, run = %run_id, "the run log was not copied"),
    }
}

/// Reads the session's frames into a queue, so a frame is never lost to a cancelled read.
async fn read_frames(
    driver: Arc<DriverContext>,
    session: String,
    frames: mpsc::Sender<Result<CoordinatorToHost, String>>,
) {
    loop {
        let read = match drive(SessionOperation::receive(session.clone()), &driver).await {
            Ok(Some(frame)) => Ok(frame),
            Ok(None) => Err("the coordinator ended its channel".to_owned()),
            Err(error) => Err(error.to_string()),
        };
        let last = read.is_err();
        if frames.send(read).await.is_err() || last {
            return;
        }
    }
}

struct UploadPart {
    call_id: u64,
    seq: u64,
    bytes: Vec<u8>,
    eof: bool,
}

struct UploadStream {
    tx: mpsc::Sender<UploadPart>,
    abort: CancellationToken,
}

/// Sends one coordinator RPC reply from any session task.
async fn send_reply(driver: &DriverContext, session: &str, call_id: u64, result: HostRpcResult) {
    let message = HostToCoordinator::RpcResponse { call_id, result };
    let send = SessionOperation::send(session.to_owned(), message);
    if let Err(error) = drive(send, driver).await {
        warn!(%error, session, "a coordinator answer was not sent");
    }
}

/// Feeds queued upload chunks into `body_tx` on the upload task so slow storage never stalls
/// the session loop. Returns the waiting `(call_id, seq)` when EOF or an early write failure hits,
/// and closes `body_tx` with that.
async fn forward_upload(
    target: (&DriverContext, &str),
    mut chunks: mpsc::Receiver<UploadPart>,
    body_tx: mpsc::Sender<Result<Vec<u8>, std::io::Error>>,
    completed: Arc<AtomicBool>,
    abort: CancellationToken,
) -> Option<(u64, u64)> {
    let (driver, session) = target;
    loop {
        let next = tokio::select! {
            biased;
            () = abort.cancelled() => return None,
            item = chunks.recv() => item,
        };
        let part = next?;
        if !part.bytes.is_empty() {
            let sent = tokio::select! {
                biased;
                () = abort.cancelled() => return None,
                sent = body_tx.send(Ok(part.bytes)) => sent,
            };
            if sent.is_err() {
                return Some((part.call_id, part.seq));
            }
        }
        if part.eof {
            completed.store(true, Ordering::Release);
            return Some((part.call_id, part.seq));
        }
        let ack = HostRpcResult::UploadAck {
            seq: part.seq,
            receipt: None,
        };
        send_reply(driver, session, part.call_id, ack).await;
    }
}

/// Streams chunks from `rx` into a blob write; closing without `completed` yields an error so a
/// dropped or aborted upload is never committed.
fn upload_stream(
    mut rx: mpsc::Receiver<Result<Vec<u8>, std::io::Error>>,
    completed: Arc<AtomicBool>,
) -> ByteStream {
    let mut failed = false;
    let chunks = futures_util::stream::poll_fn(move |cx| {
        if failed {
            return std::task::Poll::Ready(None);
        }
        match rx.poll_recv(cx) {
            std::task::Poll::Ready(Some(item)) => std::task::Poll::Ready(Some(item)),
            std::task::Poll::Ready(None) => {
                if completed.load(Ordering::Acquire) {
                    std::task::Poll::Ready(None)
                } else {
                    failed = true;
                    std::task::Poll::Ready(Some(Err(std::io::Error::other(
                        "upload ended before completion",
                    ))))
                }
            }
            std::task::Poll::Pending => std::task::Poll::Pending,
        }
    });
    BackendStream::new(chunks.map(|item| item.map(bytes_of)))
}

/// One open coordinator session of a run.
struct Session<'a> {
    ctx: &'a JobContext,
    realm_id: RealmId,
    run: WorkflowRunRecord,
    uploads: Uploads,
    streams: BTreeMap<String, UploadStream>,
    calls: JoinSet<()>,
    /// The log pages the holders of the run group's records got so far.
    sent: Arc<AtomicU32>,
    /// Serializes periodic and terminal log replication passes so older snapshots cannot overtake.
    replicate_gate: Arc<Mutex<()>>,
    /// The coordinator reported the end of the run.
    reported: bool,
    /// The start came to its own end, which closed the session.
    over: bool,
}

/// A start that lost its claim is dropped where it stands, and its coordinator ends with it.
impl Drop for Session<'_> {
    fn drop(&mut self) {
        if self.over {
            return;
        }
        let (driver, session) = (self.ctx.driver.clone(), session_name(&self.run));
        if let Ok(runtime) = tokio::runtime::Handle::try_current() {
            runtime.spawn(async move {
                let close = SessionOperation::close(session.clone());
                if let Err(error) = drive(close, &driver).await {
                    warn!(%error, session, "the session of a lost start was not closed");
                }
            });
        }
    }
}

impl<'a> Session<'a> {
    fn new(
        ctx: &'a JobContext,
        spec: &WorkflowRunSpec,
        run: WorkflowRunRecord,
        replicate_gate: Arc<Mutex<()>>,
    ) -> Self {
        Self {
            ctx,
            realm_id: spec.realm_id,
            run,
            uploads: Uploads::default(),
            streams: BTreeMap::new(),
            calls: JoinSet::new(),
            sent: Arc::default(),
            replicate_gate,
            reported: false,
            over: false,
        }
    }

    /// The outcome, and whether the coordinator reported it, which stops the jobs before.
    async fn run(mut self) -> (JobRunOutcome, bool) {
        let (sender, mut frames) = mpsc::channel(FRAME_QUEUE);
        let driver = self.ctx.driver.clone();
        let frames_of = read_frames(driver, session_name(&self.run), sender);
        let reader = AbortOnDropHandle::new(tokio::spawn(frames_of));
        let mut deadline: Option<tokio::time::Instant> = None;
        let mut copies = tokio::time::interval(REPLICATE_EVERY);
        let outcome = loop {
            let grace = async {
                match deadline {
                    Some(at) => tokio::time::sleep_until(at).await,
                    None => std::future::pending().await,
                }
            };
            tokio::select! {
                biased;
                () = self.ctx.shutdown.cancelled() => break self.shutdown().await,
                () = self.ctx.cancel.cancelled(), if deadline.is_none() => {
                    deadline = Some(tokio::time::Instant::now() + CANCEL_GRACE);
                    self.cancel().await;
                }
                () = grace => {
                    let finish = FinishRunOperation::cancel_timed_out(&self.run);
                    break self.record_end(finish, None).await;
                }
                frame = frames.recv() => match frame {
                    Some(Ok(frame)) => {
                        if let Some(outcome) = self.frame(frame).await {
                            break outcome;
                        }
                    }
                    Some(Err(reason)) => {
                        let (run, begun) = (self.run.run_id, Some(&self.run));
                        break Self::interrupt(self.ctx, run, begun, reason).await;
                    }
                    None => {
                        let reason = "the coordinator channel closed".to_owned();
                        let (run, begun) = (self.run.run_id, Some(&self.run));
                        break Self::interrupt(self.ctx, run, begun, reason).await;
                    }
                },
                Some(_) = self.calls.join_next() => {}
                _ = copies.tick() => {
                    if let Ok(guard) = self.replicate_gate.clone().try_lock_owned() {
                        let driver = self.ctx.driver.clone();
                        let local = (self.ctx.owner_node_id, self.realm_id);
                        let run_id = self.run.run_id;
                        let sent = self.sent.clone();
                        self.calls.spawn(async move {
                            let _guard = guard;
                            replicate(driver, run_id, local, sent).await;
                        });
                    }
                }
            }
        };
        reader.abort();
        self.calls.abort_all();
        self.over = true;
        (outcome, self.reported)
    }

    /// This node as a call sees it now: its routing and its fresh heartbeats.
    fn call_node(&self) -> CallNode {
        let driver = &self.ctx.driver;
        let now_ms = unix_timestamp_millis();
        let serving = driver.node_and_realm();
        let ingress =
            ingress_node(serving, driver.fresh_heartbeats(), now_ms).unwrap_or_else(|| {
                IngressNode {
                    local: self.ctx.owner_node_id,
                    realm_id: self.realm_id,
                    now_ms,
                    fresh: Default::default(),
                }
            });
        CallNode {
            node_id: self.ctx.owner_node_id,
            realm_id: self.realm_id,
            routing: node_routing(driver),
            ingress,
            disabled: (driver.jobs_runtime.as_ref())
                .map(|runtime| runtime.disabled_features())
                .unwrap_or_default(),
        }
    }

    /// Answers a call beside the others; each sends its own answer when it is done.
    fn spawn(&mut self, answer: AnswerCallOperation) {
        let driver = self.ctx.driver.clone();
        let run_id = self.run.run_id;
        self.calls.spawn(async move {
            if let Err(error) = drive(answer, &driver).await {
                warn!(%error, run = %run_id, "a coordinator call was not answered");
            }
        });
    }

    /// Opens a streaming blob write for an accepted upload so chunks never accumulate in RAM.
    fn open_upload(&mut self, call_id: u64, target: Target, size: u64) {
        let (chunk_tx, chunk_rx) = mpsc::channel(UPLOAD_QUEUE);
        let (body_tx, body_rx) = mpsc::channel(STREAM_BUFFER);
        let completed = Arc::new(AtomicBool::new(false));
        let abort = CancellationToken::new();
        let node = self.call_node();
        let write = WriteObjectOperation::new(
            (self.run.clone(), node.node_id),
            node.routing,
            target,
            WriteBody::Stream {
                body: upload_stream(body_rx, completed.clone()),
                size: Some(size),
            },
        );
        let driver = self.ctx.driver.clone();
        let session = session_name(&self.run);
        let stop = abort.clone();
        self.calls.spawn(async move {
            let write_fut = async {
                // On a task of its own, as only a write that ends frees what it holds in storage.
                match drive_owned(write, &driver).await {
                    Ok(result) => result,
                    Err(error) => HostRpcResult::Failed(call_failure(error)),
                }
            };
            let forward_fut =
                forward_upload((&driver, &session), chunk_rx, body_tx, completed, stop);
            let (answer, waiting) = tokio::join!(write_fut, forward_fut);
            if let Some((reply_id, seq)) = waiting {
                let result = match answer {
                    HostRpcResult::UploadAck { receipt, .. } => {
                        HostRpcResult::UploadAck { seq, receipt }
                    }
                    other => other,
                };
                send_reply(&driver, &session, reply_id, result).await;
            }
        });
        self.uploads.open(call_id, size);
        self.streams.insert(
            upload_id(call_id),
            UploadStream {
                tx: chunk_tx,
                abort,
            },
        );
    }

    /// Enqueues one upload chunk without waiting for storage; refuses overflow or ended uploads.
    async fn queue_part(&mut self, id: &str, call_id: u64, part: UploadPart) {
        let send = match part.eof {
            true => self
                .streams
                .remove(id)
                .map(|stream| (stream.tx.try_send(part), stream.abort)),
            false => self
                .streams
                .get(id)
                .map(|stream| (stream.tx.try_send(part), stream.abort.clone())),
        };
        let error = match send {
            Some((Ok(()), _)) => return,
            Some((Err(mpsc::error::TrySendError::Full(_)), abort)) => {
                abort.cancel();
                ContractError::invalid(format!("too many pending chunks for {id}"))
            }
            Some((Err(mpsc::error::TrySendError::Closed(_)), _)) => {
                ContractError::internal("upload ended")
            }
            None => ContractError::internal("lost upload"),
        };
        self.uploads.abort(id);
        if let Some(stream) = self.streams.remove(id) {
            stream.abort.cancel();
        }
        self.reply(call_id, HostRpcResult::Failed(error)).await;
    }

    /// Sends one answer the session decided without an operation of its own.
    async fn reply(&self, call_id: u64, result: HostRpcResult) {
        send_reply(&self.ctx.driver, &session_name(&self.run), call_id, result).await;
    }

    async fn frame(&mut self, frame: CoordinatorToHost) -> Option<JobRunOutcome> {
        match inbound(frame) {
            Inbound::Call { call_id, request } => {
                let answer =
                    AnswerCallOperation::new(self.run.clone(), self.call_node(), call_id, request);
                self.spawn(answer);
            }
            Inbound::UploadStart {
                call_id,
                address,
                size,
            } => {
                let open = OpenUploadOperation::new(
                    self.run.clone(),
                    self.ctx.owner_node_id,
                    call_id,
                    address,
                );
                match drive(open, &self.ctx.driver).await {
                    Ok(Some(target)) => self.open_upload(call_id, target, size),
                    Ok(None) => {}
                    Err(error) => warn!(%error, run = %self.run.run_id, "an upload was not opened"),
                }
            }
            Inbound::UploadChunk {
                call_id,
                upload_id,
                seq,
                bytes,
                eof,
            } => match self.uploads.chunk(&upload_id, seq, bytes, eof) {
                Chunk::Answer(result) => self.reply(call_id, result).await,
                Chunk::Abort(error) => {
                    if let Some(stream) = self.streams.remove(&upload_id) {
                        stream.abort.cancel();
                    }
                    self.reply(call_id, HostRpcResult::Failed(error)).await;
                }
                Chunk::Forward { seq, bytes } => {
                    let part = UploadPart {
                        call_id,
                        seq,
                        bytes,
                        eof: false,
                    };
                    self.queue_part(&upload_id, call_id, part).await;
                }
                Chunk::Finish { seq, bytes } => {
                    let part = UploadPart {
                        call_id,
                        seq,
                        bytes,
                        eof: true,
                    };
                    self.queue_part(&upload_id, call_id, part).await;
                }
            },
            Inbound::Event(event) => {
                let apply =
                    ApplyEventOperation::new(self.run.run_id, &event).of_start(self.run.attempts);
                if let Err(error) = drive(apply, &self.ctx.driver).await {
                    warn!(%error, run = %self.run.run_id, "a live event was not stored");
                }
            }
            Inbound::Finished(finished) => return Some(self.finished(finished).await),
            Inbound::Unexpected(what) => {
                warn!(run = %self.run.run_id, what, "the coordinator sent an unexpected frame");
            }
        }
        None
    }

    async fn finished(&mut self, finished: RunFinishedPayload) -> JobRunOutcome {
        self.reported = true;
        let finish = FinishRunOperation::reported(&self.run, &finished);
        self.record_end(finish, finished.error).await
    }

    async fn record_end(
        &mut self,
        finish: FinishRunOperation,
        error: Option<String>,
    ) -> JobRunOutcome {
        let result = drive(finish, &self.ctx.driver).await;
        finish_outcome(self.run.run_id, result, error)
    }

    /// Asks the coordinator to stop the run; a coordinator that cannot be told ends it here.
    async fn cancel(&mut self) {
        let cancel = SessionOperation::cancel(session_name(&self.run), "the run was cancelled");
        if let Err(error) = drive(cancel, &self.ctx.driver).await {
            warn!(%error, run = %self.run.run_id, "the coordinator was not told to stop");
        }
    }

    /// The node stops: the session ends, the children run on, and the next attempt adopts them.
    async fn shutdown(&mut self) -> JobRunOutcome {
        let close = SessionOperation::close(session_name(&self.run));
        if let Err(error) = drive(close, &self.ctx.driver).await {
            warn!(%error, run = %self.run.run_id, "the coordinator session was not closed");
        }
        JobRunOutcome::Interrupted
    }

    /// The coordinator broke off: another attempt replays the run, or the last one leaves it
    /// unknown without a verdict. Work finished since `begun` starts a new count of attempts.
    async fn interrupt(
        ctx: &JobContext,
        run_id: Ulid,
        begun: Option<&WorkflowRunRecord>,
        reason: String,
    ) -> JobRunOutcome {
        let interrupt = InterruptRunOperation::new(run_id, ctx.final_attempt, reason.clone());
        let result = drive(interrupt.since(begun), &ctx.driver).await;
        if matches!(result, Ok(Interrupted::Progressed)) {
            ctx.progress.checkpoint();
        }
        interrupt_outcome(run_id, result, reason)
    }
}

#[cfg(test)]
#[path = "coordinator_tests.rs"]
mod tests;
