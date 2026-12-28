//! A scripted Aruna host over in-memory pipes: greets the coordinator, sends requests, answers
//! its calls from memory and records the run log, the tasks and the live events.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::{BTreeMap, HashMap};
use std::pin::Pin;
use std::process::Stdio;
use std::time::Duration;

use aruna_coordinator::{ServeError, ServeOptions, serve_streams};
use aruna_workflow_contract::host::{
    DirectoryFile, ListEntry, STDOUT_FILE, StartTask, StorageEntry, TAIL_BYTES, TaskFinished,
    TaskOutput, UploadReceipt,
};
use aruna_workflow_contract::message::RunFinishedPayload;
use aruna_workflow_contract::preflight::{RunLogEntry, RunLogPage};
use aruna_workflow_contract::{
    ContractError, CoordinatorMode, CoordinatorToHost, DATA_CHUNK_BYTES, HostRpcRequest,
    HostRpcResult, HostToCoordinator, LiveWorkflowEvent, PROTOCOL_VERSION, PreflightKind,
    PreflightResult, decode_frame_len, decode_message, encode_message,
};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::process::Command;
use tokio::task::JoinHandle;

/// How long a test waits for one frame before it fails instead of hanging.
const PATIENCE: Duration = Duration::from_secs(600);

pub struct FakeHost {
    reader: Pin<Box<dyn AsyncRead + Send>>,
    writer: Pin<Box<dyn AsyncWrite + Send>>,
    /// Bytes of frames that `receive` has not given out yet.
    received: Vec<u8>,
    pub served: Option<JoinHandle<Result<(), ServeError>>>,
    next_request: u64,
}

/// What a host learns from the greeting.
pub struct Greeting {
    pub protocol_version: u32,
    pub capabilities: Vec<String>,
}

impl FakeHost {
    /// Starts a coordinator session over pipes; the greeting is the test's to send.
    pub fn connect(options: ServeOptions) -> FakeHost {
        let (host, coordinator) = tokio::io::duplex(1 << 20);
        let (read, write) = tokio::io::split(coordinator);
        let served = tokio::spawn(serve_streams(read, write, options));
        let (reader, writer) = tokio::io::split(host);
        FakeHost {
            reader: Box::pin(reader),
            writer: Box::pin(writer),
            received: Vec::new(),
            served: Some(served),
            next_request: 1,
        }
    }

    /// Starts and greets the coordinator program as a node does, and gives its process id. Only
    /// that program is also the worker for JavaScript; the program of the tests is not.
    pub async fn program(mode: CoordinatorMode, run_id: &str) -> (FakeHost, u32) {
        let mut child = Command::new(env!("CARGO_BIN_EXE_aruna-coordinator"))
            .env_clear()
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .kill_on_drop(true)
            .spawn()
            .expect("the coordinator starts");
        let id = child.id().expect("a process id");
        let mut host = FakeHost {
            reader: Box::pin(child.stdout.take().expect("an output")),
            writer: Box::pin(child.stdin.take().expect("an input")),
            received: Vec::new(),
            served: Some(tokio::spawn(async move {
                let ended = child.wait().await.expect("the program ends");
                assert!(ended.success(), "{ended}");
                Ok(())
            })),
            next_request: 1,
        };
        host.greet(PROTOCOL_VERSION, mode, run_id).await;
        (host, id)
    }

    /// Connects and greets with this protocol's version.
    pub async fn greeted(mode: CoordinatorMode, run_id: &str) -> (FakeHost, Greeting) {
        let mut host = FakeHost::connect(ServeOptions::default());
        let greeting = host.greet(PROTOCOL_VERSION, mode, run_id).await;
        (host, greeting)
    }

    pub async fn greet(&mut self, version: u32, mode: CoordinatorMode, run_id: &str) -> Greeting {
        self.send(&HostToCoordinator::Hello {
            protocol_version: version,
            run_id: run_id.into(),
            claim_token_digest: "blake3:claim".into(),
            mode,
        })
        .await;
        match self.receive().await {
            Some(CoordinatorToHost::HelloAck {
                protocol_version,
                capabilities,
                uwe_revision,
            }) => {
                assert_eq!(uwe_revision, aruna_coordinator::UWE_REVISION);
                Greeting {
                    protocol_version,
                    capabilities,
                }
            }
            other => panic!("expected a greeting, got {other:?}"),
        }
    }

    pub async fn send(&mut self, message: &HostToCoordinator) {
        let frame = encode_message(message).expect("encodes");
        self.writer.write_all(&frame).await.expect("writes");
        self.writer.flush().await.expect("flushes");
    }

    /// The next frame of the coordinator; `None` once it closed the channel. A call that is
    /// dropped loses no bytes.
    pub async fn receive(&mut self) -> Option<CoordinatorToHost> {
        let read = async {
            loop {
                if let Some(prefix) = self.received.first_chunk::<4>() {
                    let end = 4 + decode_frame_len(*prefix).expect("a bounded frame");
                    if self.received.len() >= end {
                        let frame: Vec<u8> = self.received.drain(..end).collect();
                        return Some(decode_message(&frame[4..]).expect("a coordinator message"));
                    }
                }
                let read = self.reader.read_buf(&mut self.received).await;
                if read.expect("the channel works") == 0 {
                    assert!(self.received.is_empty(), "a whole frame");
                    return None;
                }
            }
        };
        tokio::time::timeout(PATIENCE, read)
            .await
            .expect("the coordinator answers in time")
    }

    /// Sends a preflight request and waits for its answer.
    pub async fn preflight(
        &mut self,
        kind: PreflightKind,
    ) -> Result<PreflightResult, ContractError> {
        let request_id = self.next_request;
        self.next_request += 1;
        self.send(&HostToCoordinator::PreflightRequest { request_id, kind })
            .await;
        match self.receive().await {
            Some(CoordinatorToHost::PreflightResponse {
                request_id: answered,
                result,
            }) if answered == request_id => result,
            Some(other) => panic!("unexpected frame {other:?}"),
            None => panic!("the coordinator closed the channel"),
        }
    }

    /// Ends the host's side of the channel without a word.
    pub async fn close_writer(&mut self) {
        self.writer.shutdown().await.expect("closes");
    }

    /// Shuts the session down and waits until it ended.
    pub async fn shutdown(mut self) -> Result<(), ServeError> {
        // After its run the program may have ended already, which a node takes no notice of either.
        let frame = encode_message(&HostToCoordinator::Shutdown).expect("encodes");
        let _ = self.writer.write_all(&frame).await;
        // The program ends only after its input is closed.
        self.writer = Box::pin(tokio::io::sink());
        while self.receive().await.is_some() {}
        self.finished().await
    }

    pub async fn finished(&mut self) -> Result<(), ServeError> {
        let served = self.served.take().expect("a session");
        tokio::time::timeout(PATIENCE, served)
            .await
            .expect("the session ends in time")
            .expect("the session task")
    }
}

/// How the fake node answers `StartTask`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TaskMode {
    /// Every expected output exists with made-up content, and the task ends with 0.
    Succeed,
    /// The task never ends by itself.
    Hold,
}

/// The fake node: its storage, uploads, run log and tasks.
pub struct MockNode {
    pub mode: TaskMode,
    /// The code other than 0 that every tool ends with and its task accepts.
    pub accepted_code: Option<i32>,
    /// Every output of a task lies on another node.
    pub away: bool,
    /// The content of every output, in place of one that names its task.
    pub content: Option<&'static str>,
    /// How many tasks the cluster kills first, as they need more memory.
    pub killed: usize,
    /// How many tasks end well first without their output files.
    pub forgetful: usize,
    /// How many tasks the node loses first, which are no failures of the workflow.
    pub lost: usize,
    /// What every Nextflow task prints, of which the node answers only the end.
    pub printed: Option<String>,
    pub files: HashMap<String, Vec<u8>>,
    uploads: HashMap<String, (String, Vec<u8>)>,
    pub log: Vec<RunLogEntry>,
    pub tasks: Vec<StartTask>,
    pub cancelled: Vec<String>,
    pub stopped_runs: Vec<String>,
    pub pinned: Vec<String>,
    pub delivered: Vec<(String, String)>,
    /// The targets of deliveries that keep a file that lies there.
    pub kept: Vec<String>,
    pub downloads: Vec<String>,
    pub listed: Vec<String>,
    /// The answer to every output delivery, in place of a delivered location.
    pub fail_delivery: Option<ContractError>,
    /// Fails `StopOrphans` to check that a continued run still finishes cleanly.
    pub fail_stop: bool,
    pub omit_sha256: bool,
    pub events: Vec<LiveWorkflowEvent>,
    pub event_seqs: Vec<u64>,
}

impl MockNode {
    pub fn new(mode: TaskMode) -> MockNode {
        MockNode {
            mode,
            accepted_code: None,
            away: false,
            content: None,
            killed: 0,
            forgetful: 0,
            lost: 0,
            printed: None,
            files: HashMap::new(),
            uploads: HashMap::new(),
            log: Vec::new(),
            tasks: Vec::new(),
            cancelled: Vec::new(),
            stopped_runs: Vec::new(),
            pinned: Vec::new(),
            delivered: Vec::new(),
            kept: Vec::new(),
            downloads: Vec::new(),
            listed: Vec::new(),
            fail_delivery: None,
            fail_stop: false,
            omit_sha256: false,
            events: Vec::new(),
            event_seqs: Vec::new(),
        }
    }

    /// The recorded run log as pages of at most `size` entries.
    pub fn pages(&self, size: usize) -> Vec<RunLogPage> {
        (self.log.chunks(size))
            .map(|entries| RunLogPage {
                entries: entries.to_vec(),
            })
            .collect()
    }

    /// The answer to a call; `None` leaves it unanswered, like a running task.
    pub fn answer(&mut self, request: HostRpcRequest) -> Option<HostRpcResult> {
        Some(match request {
            HostRpcRequest::PinImage { image, .. } => {
                self.pinned.push(image.clone());
                let name = image.split(':').next().unwrap_or(&image).to_owned();
                HostRpcResult::PinImage {
                    pinned: Some(format!("{name}@sha256:{}", "ab".repeat(32))),
                }
            }
            HostRpcRequest::StartTask(task) => {
                let task = *task;
                self.tasks.push(task.clone());
                if self.mode == TaskMode::Hold {
                    return None;
                }
                HostRpcResult::TaskFinished(Box::new(self.finish(&task)))
            }
            HostRpcRequest::CancelTask { name } => {
                self.cancelled.push(name.clone());
                HostRpcResult::TaskCancelled { name }
            }
            HostRpcRequest::StopOrphans { run_id } => {
                self.stopped_runs.push(run_id);
                if self.fail_stop {
                    return Some(HostRpcResult::Failed(ContractError::internal("stop down")));
                }
                HostRpcResult::StopOrphans {
                    stopped: self.cancelled.clone(),
                }
            }
            HostRpcRequest::StorageStat { address } => {
                if address
                    .split_once('?')
                    .is_some_and(|(_, q)| q.contains('/'))
                {
                    return Some(HostRpcResult::Failed(ContractError::invalid(format!(
                        "malformed query in {address}"
                    ))));
                }
                let Some(decoded) = decode_addr(&address) else {
                    return Some(HostRpcResult::Failed(ContractError::invalid(format!(
                        "malformed escape in {address}"
                    ))));
                };
                match self.files.get(&decoded) {
                    Some(bytes) => HostRpcResult::StorageStat {
                        entry: Some(StorageEntry {
                            directory: false,
                            size: bytes.len() as u64,
                            modified_ms: Some(1_700_000_000_000),
                            version: Some("v1".into()),
                            sha256: (!self.omit_sha256)
                                .then(|| task_model::Digest::sha256(bytes).hex().to_owned()),
                            aruna_id: Some(decoded.rsplit('/').next().unwrap_or_default().into()),
                            endpoints: vec!["node-a".into()],
                        }),
                    },
                    None => {
                        let (base, query) = split_query(&decoded);
                        let prefix = base.trim_end_matches('/').to_owned() + "/";
                        let is_dir = self.files.keys().any(|key| {
                            let (kbase, kquery) = split_query(key);
                            kquery == query && kbase.starts_with(&prefix)
                        });
                        let entry = is_dir.then(|| StorageEntry {
                            directory: true,
                            size: 0,
                            modified_ms: None,
                            version: None,
                            sha256: None,
                            aruna_id: None,
                            endpoints: Vec::new(),
                        });
                        HostRpcResult::StorageStat { entry }
                    }
                }
            }
            HostRpcRequest::StorageList { address } => {
                if address
                    .split_once('?')
                    .is_some_and(|(_, q)| q.contains('/'))
                {
                    return Some(HostRpcResult::Failed(ContractError::invalid(format!(
                        "malformed query in {address}"
                    ))));
                }
                self.listed.push(address.clone());
                let Some(decoded) = decode_addr(&address) else {
                    return Some(HostRpcResult::Failed(ContractError::invalid(format!(
                        "malformed escape in {address}"
                    ))));
                };
                let (base, query) = split_query(&decoded);
                let prefix = base.trim_end_matches('/').to_owned() + "/";
                let mut entries: BTreeMap<String, bool> = BTreeMap::new();
                for key in self.files.keys() {
                    let (kbase, kquery) = split_query(key);
                    if kquery != query {
                        continue;
                    }
                    let Some(path) = kbase.strip_prefix(&prefix) else {
                        continue;
                    };
                    match path.split_once('/') {
                        Some((folder, _)) => entries.insert(folder.into(), true),
                        None => entries.insert(path.into(), false),
                    };
                }
                HostRpcResult::StorageList {
                    entries: (entries.into_iter())
                        .map(|(name, directory)| ListEntry { name, directory })
                        .collect(),
                }
            }
            HostRpcRequest::StorageDownload { address, offset } => {
                if address
                    .split_once('?')
                    .is_some_and(|(_, q)| q.contains('/'))
                {
                    return Some(HostRpcResult::Failed(ContractError::invalid(format!(
                        "malformed query in {address}"
                    ))));
                }
                self.downloads.push(address.clone());
                let Some(decoded) = decode_addr(&address) else {
                    return Some(HostRpcResult::Failed(ContractError::invalid(format!(
                        "malformed escape in {address}"
                    ))));
                };
                // Every file here has the one version that a stat tells.
                let named = decoded.strip_suffix("?version=v1").unwrap_or(&decoded);
                let Some(bytes) = self.files.get(&decoded).or_else(|| self.files.get(named)) else {
                    let message = format!("no file {address}");
                    return Some(HostRpcResult::Failed(ContractError::NotFound { message }));
                };
                let start = (offset as usize).min(bytes.len());
                let end = (start + DATA_CHUNK_BYTES).min(bytes.len());
                HostRpcResult::StorageChunk {
                    bytes: bytes[start..end].to_vec(),
                    eof: end == bytes.len(),
                    version: Some("v1".into()),
                }
            }
            HostRpcRequest::StorageUploadStart { address, .. } => {
                let upload_id = format!("upload-{}", self.uploads.len() + 1);
                self.uploads
                    .insert(upload_id.clone(), (address, Vec::new()));
                HostRpcResult::UploadStarted { upload_id }
            }
            HostRpcRequest::StorageUploadChunk {
                upload_id,
                seq,
                bytes,
                eof,
            } => {
                let upload = self.uploads.get_mut(&upload_id).expect("an open upload");
                upload.1.extend_from_slice(&bytes);
                let receipt = eof.then(|| {
                    let (address, bytes) = self.uploads.remove(&upload_id).expect("open");
                    let size = bytes.len() as u64;
                    self.files.insert(address.clone(), bytes);
                    UploadReceipt {
                        address,
                        size,
                        version: Some("v1".into()),
                        sha256: None,
                    }
                });
                HostRpcResult::UploadAck { seq, receipt }
            }
            HostRpcRequest::TaskDirectoryPage { .. } => {
                HostRpcResult::Failed(ContractError::NotFound {
                    message: "no paged remote directory in mock host".into(),
                })
            }
            HostRpcRequest::DeliverOutput {
                source_ref,
                target_path,
                create_only,
            } => {
                // An outage passes, a refusal stays.
                let outage = matches!(self.fail_delivery, Some(ContractError::Internal { .. }));
                let failed = match outage {
                    true => self.fail_delivery.take(),
                    false => self.fail_delivery.clone(),
                };
                if let Some(error) = failed {
                    return Some(HostRpcResult::Failed(error));
                }
                if create_only {
                    self.kept.push(target_path.clone());
                }
                self.delivered.push((source_ref, target_path.clone()));
                HostRpcResult::Delivered {
                    location: format!("aruna://delivered/{target_path}"),
                }
            }
            HostRpcRequest::RunLogBegin { run_start_json } => {
                self.log.push(RunLogEntry::Begin { run_start_json });
                HostRpcResult::RunLogAck { seq: 0 }
            }
            HostRpcRequest::RunLogAppend {
                seq, change_json, ..
            } => {
                self.log.push(RunLogEntry::Change { seq, change_json });
                HostRpcResult::RunLogAck { seq }
            }
        })
    }

    /// Ends a task with 0 and one made-up file per expected output.
    fn finish(&mut self, task: &StartTask) -> TaskFinished {
        if self.killed > 0 {
            self.killed -= 1;
            return TaskFinished {
                exit_code: Some(137),
                error: Some("backend failure: oom-killed".into()),
                ..TaskFinished::default()
            };
        }
        if self.lost > 0 {
            self.lost -= 1;
            return TaskFinished {
                error: Some("the node that ran the task left the realm".into()),
                retryable: true,
                ..TaskFinished::default()
            };
        }
        let mut outputs = Vec::new();
        let mut stdout_tail = format!("ran {}\n", task.name).into_bytes();
        if let Some(printed) = &self.printed {
            let start = printed.len().saturating_sub(TAIL_BYTES as usize);
            stdout_tail = printed.as_bytes()[start..].to_vec();
        }
        let forgets = self.forgetful > 0;
        self.forgetful = self.forgetful.saturating_sub(1);
        for (index, expected) in task.expected_outputs.iter().enumerate() {
            if forgets {
                break;
            }
            let whole = expected.pattern == STDOUT_FILE;
            if expected.pattern == "cwl.output.json" || (whole && self.printed.is_none()) {
                continue;
            }
            let query = if self.away { "?node=peer" } else { "" };
            let address = format!("aruna://object/{}-{index}{query}", task.name);
            let content = match self.content {
                _ if whole => self.printed.clone().unwrap_or_default(),
                Some(content) => content.to_owned(),
                None => format!("output {} of {}\n", expected.pattern, task.step_id),
            };
            // An output of this name is a folder with one file.
            let inside = (expected.pattern.trim_end_matches('/') == "dir").then(|| DirectoryFile {
                path: "in.txt".into(),
                address: address.clone(),
                size: content.len() as u64,
            });
            self.files
                .insert(address.clone(), content.clone().into_bytes());
            outputs.push(TaskOutput {
                path: expected.pattern.trim_end_matches('/').to_owned(),
                directory: inside.is_some(),
                address,
                digest: None,
                size: content.len() as u64,
                files: inside.into_iter().collect(),
                files_token: None,
            });
        }
        TaskFinished {
            exit_code: Some(0),
            accepted_code: self.accepted_code,
            outputs,
            stdout_tail,
            started: Some(1_700_000_000.5),
            ended: Some(1_700_000_002.0),
            ..TaskFinished::default()
        }
    }
}

fn split_query(address: &str) -> (&str, &str) {
    match address.split_once('?') {
        Some((path, query))
            if !query.is_empty()
                && query.split('&').all(|pair| {
                    matches!(pair.split_once('='), Some(("version" | "node", v)) if !v.is_empty())
                }) =>
        {
            (path, query)
        }
        _ => (address, ""),
    }
}

fn decode_addr(address: &str) -> Option<String> {
    let (path, query) = split_query(address);
    let decoded = aruna_workflow_contract::host::decode_key(path)?;
    Some(match query.is_empty() {
        true => decoded,
        false => format!("{decoded}?{query}"),
    })
}

/// Drives a run session to its end: answers every call of the coordinator, records the
/// events, and sends `Cancel` once `cancel_after` tasks started.
pub async fn drive_run(
    host: &mut FakeHost,
    node: &mut MockNode,
    cancel_after: Option<usize>,
) -> RunFinishedPayload {
    let mut cancel_sent = false;
    loop {
        match host.receive().await {
            Some(CoordinatorToHost::RpcRequest { call_id, request }) => {
                if let Some(result) = node.answer(request) {
                    let message = HostToCoordinator::RpcResponse { call_id, result };
                    host.send(&message).await;
                }
                let due = cancel_after.is_some_and(|count| node.tasks.len() >= count);
                if due && !cancel_sent {
                    cancel_sent = true;
                    let reason = "the owner cancelled the run".to_owned();
                    host.send(&HostToCoordinator::Cancel { reason }).await;
                }
            }
            Some(CoordinatorToHost::LiveEvent { seq, event }) => {
                node.event_seqs.push(seq);
                node.events.push(event);
            }
            Some(CoordinatorToHost::RunFinished(finished)) => return finished,
            Some(other) => panic!("unexpected frame {other:?}"),
            None => panic!("the coordinator closed the channel before the run ended"),
        }
    }
}
