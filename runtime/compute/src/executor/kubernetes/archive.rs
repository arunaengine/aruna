//! Builds the input tar stream and moves inputs and outputs through helper pod execs.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::future::Future;
use std::io::{self, Read, Write};
use std::pin::Pin;

use aruna_core::compute::{
    BackendError, FenceContext, MAX_OUTPUT_MATCHES, OutputMatcher, TaskOutput,
};
use bytes::Bytes;
use futures_util::StreamExt;
use k8s_openapi::api::core::v1::Pod;
use k8s_openapi::apimachinery::pkg::apis::meta::v1::Status;
use kube::ResourceExt;
use kube::api::AttachParams;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWriteExt};
use tokio::runtime::Handle;
use tokio::sync::mpsc;
use tokio_util::io::{StreamReader, SyncIoBridge};

use super::manifest::{HELPER_PATH, StageMarker, WORKSPACE_PATH};
use super::{
    EXEC_JOIN_TIMEOUT, FETCH_RANGE_BYTES, KubernetesBackend, MAX_LISTING_BYTES, RANGE_TRIES,
    STREAM_BUF_BYTES, io_error, kube_error, remote_error,
};
use crate::executor::channel::ChannelStream;
use crate::executor::staging::StagePlan;

/// Exit code of the helper's `fetch` for an output that is missing or no regular file.
const MISSING_OUTPUT: &str = "3";
/// Exit code of the helper's `list` for a folder over one of the limits of a listing.
const LISTING_LIMIT: &str = "4";
/// Exit code of the helper for a folder or file whose permissions forbid to read it.
const UNREADABLE_OUTPUT: &str = "5";

impl KubernetesBackend {
    pub(super) async fn stage_archive(
        &self,
        pod: &Pod,
        plan: StagePlan,
        marker: &StageMarker,
    ) -> Result<(), BackendError> {
        let marker = serde_json::to_string(marker)
            .map_err(|error| BackendError::Api(format!("serialize stage marker: {error}")))?;
        let params = AttachParams::default()
            .container("helper")
            .stdin(true)
            .stdout(false)
            .stderr(false)
            .max_stdin_buf_size(STREAM_BUF_BYTES);
        let mut attached = self
            .pods()
            .exec(
                &pod.name_any(),
                [
                    HELPER_PATH,
                    "stage",
                    "--workspace",
                    "/workspace",
                    "--sentinel",
                    "/workspace/.aruna-stage",
                    "--marker",
                    &marker,
                ],
                &params,
            )
            .await
            .map_err(kube_error)?;
        let mut stdin = attached.stdin().ok_or_else(|| {
            BackendError::Api("stage exec did not expose standard input".to_string())
        })?;
        let (tx, mut rx) = mpsc::channel(4);
        let builder = tokio::task::spawn_blocking(move || build_archive(tx, plan));
        while let Some(chunk) = rx.recv().await {
            stdin.write_all(&chunk?).await.map_err(io_error)?;
        }
        stdin.shutdown().await.map_err(io_error)?;
        drop(stdin);
        let built = builder
            .await
            .map_err(|error| BackendError::Api(format!("stage archive task failed: {error}")))?;
        built?;
        join_exec(attached).await
    }

    /// Enumerate the workspace below `prefix` through a helper Pod and keep the
    /// paths the pattern selects. The helper emits NUL-terminated paths closed
    /// by an empty record and the decimal path count.
    pub(super) async fn list_archive(
        &self,
        context: &FenceContext,
        prefix: &str,
        glob: &OutputMatcher,
    ) -> Result<Vec<String>, BackendError> {
        let pod = self.fetch_helper(context).await?;
        let params = AttachParams::default()
            .container("helper")
            .stdin(false)
            .stdout(true)
            .stderr(false)
            .max_stdout_buf_size(STREAM_BUF_BYTES);
        async {
            let mut attached = self
                .pods()
                .exec(
                    &pod.name_any(),
                    [
                        HELPER_PATH,
                        "list",
                        "--workspace",
                        WORKSPACE_PATH,
                        "--prefix",
                        prefix,
                    ],
                    &params,
                )
                .await
                .map_err(kube_error)?;
            let stdout = attached.stdout().ok_or_else(|| {
                BackendError::Api("list exec did not expose standard output".to_string())
            })?;
            let mut listing = Vec::new();
            // A helper wedged mid-listing must not stall the capture forever.
            let read = tokio::time::timeout(
                EXEC_JOIN_TIMEOUT,
                stdout.take(MAX_LISTING_BYTES).read_to_end(&mut listing),
            )
            .await
            .map_err(|_| BackendError::Timeout("output listing read timed out".to_string()))?;
            if let Err(error) = read {
                return Err(joined_error(join_exec(attached), io_error(error)).await);
            }
            join_exec(attached).await?;
            select_listed(&listing, glob)
        }
        .await
    }

    pub(super) async fn fetch_archive(
        &self,
        context: &FenceContext,
        path: &str,
    ) -> Result<TaskOutput, BackendError> {
        let pod = self.fetch_helper(context).await?.name_any();
        let (size, reader, join) = self.open_range(&pod, path, (0, FETCH_RANGE_BYTES)).await?;
        let (tx, rx) = mpsc::channel(4);
        let backend = self.clone();
        let path = path.to_string();
        tokio::spawn(async move {
            let open = |range| backend.open_range(&pod, &path, range);
            stream_ranges(&path, size, (reader, join), open, tx).await;
        });
        Ok(TaskOutput {
            size,
            chunks: Box::pin(ChannelStream(rx)),
        })
    }

    /// Start one fetch exec from `offset` and read the file size it reports first.
    async fn open_range(
        &self,
        pod: &str,
        path: &str,
        (offset, length): (u64, u64),
    ) -> Result<(u64, RangeBody, ExecJoin), BackendError> {
        let params = AttachParams::default()
            .container("helper")
            .stdin(false)
            .stdout(true)
            .stderr(false)
            .max_stdout_buf_size(STREAM_BUF_BYTES);
        let (offset, length) = (offset.to_string(), length.to_string());
        let mut attached = self
            .pods()
            .exec(
                pod,
                [
                    HELPER_PATH,
                    "fetch",
                    "--workspace",
                    WORKSPACE_PATH,
                    "--path",
                    path,
                    "--offset",
                    &offset,
                    "--length",
                    &length,
                ],
                &params,
            )
            .await
            .map_err(kube_error)?;
        let stdout = attached.stdout().ok_or_else(|| {
            BackendError::Api("fetch exec did not expose standard output".to_string())
        })?;
        let mut reader: RangeBody = Box::pin(stdout);
        let (size, join) = read_size(path, &mut reader, Box::pin(join_exec(attached))).await?;
        Ok((size, reader, join))
    }
}

fn build_archive(
    tx: mpsc::Sender<Result<Bytes, BackendError>>,
    plan: StagePlan,
) -> Result<(), BackendError> {
    // The workspace volume is sized for the inputs; their sum only must not wrap.
    plan.entries
        .iter()
        .try_fold(0u64, |total, entry| total.checked_add(entry.size))
        .ok_or_else(|| BackendError::InvalidSpec("staged input size overflows".to_string()))?;
    let writer = ArchiveWriter { tx };
    let mut builder = tar::Builder::new(writer);
    for output in &plan.layout.output_parents {
        let mut header = tar::Header::new_gnu();
        header.set_entry_type(tar::EntryType::Directory);
        header.set_mode(0o770);
        header.set_size(0);
        header.set_cksum();
        builder
            .append_data(
                &mut header,
                output.strip_prefix("/").unwrap_or(output),
                io::empty(),
            )
            .map_err(io_error)?;
    }
    let handle = Handle::current();
    for entry in plan.entries {
        let mut header = tar::Header::new_gnu();
        header.set_entry_type(tar::EntryType::Regular);
        header.set_mode(0o440);
        header.set_size(entry.size);
        header.set_cksum();
        let stream = entry
            .stream
            .map(|chunk| chunk.map_err(|error| io::Error::other(error.to_string())));
        let reader = SyncIoBridge::new_with_handle(StreamReader::new(stream), handle.clone());
        let mut reader = ExactReader {
            inner: reader,
            remaining: entry.size,
        };
        builder
            .append_data(
                &mut header,
                entry.path.strip_prefix("/").unwrap_or(&entry.path),
                &mut reader,
            )
            .map_err(io_error)?;
        if reader.remaining != 0 {
            return Err(BackendError::InvalidSpec(format!(
                "input `{}` ended before its declared size",
                entry.path.display()
            )));
        }
        let mut extra = [0u8; 1];
        if reader.inner.read(&mut extra).map_err(io_error)? != 0 {
            return Err(BackendError::InvalidSpec(format!(
                "input `{}` exceeds its declared size",
                entry.path.display()
            )));
        }
    }
    builder.finish().map_err(io_error)
}

struct ExactReader<R> {
    inner: R,
    remaining: u64,
}

impl<R: Read> Read for ExactReader<R> {
    fn read(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
        if self.remaining == 0 {
            return Ok(0);
        }
        let limit = usize::try_from(self.remaining)
            .unwrap_or(usize::MAX)
            .min(buffer.len());
        let read = self.inner.read(&mut buffer[..limit])?;
        self.remaining = self.remaining.saturating_sub(read as u64);
        Ok(read)
    }
}

struct ArchiveWriter {
    tx: mpsc::Sender<Result<Bytes, BackendError>>,
}

impl Write for ArchiveWriter {
    fn write(&mut self, buffer: &[u8]) -> io::Result<usize> {
        self.tx
            .blocking_send(Ok(Bytes::copy_from_slice(buffer)))
            .map_err(|_| io::Error::new(io::ErrorKind::BrokenPipe, "stage receiver closed"))?;
        Ok(buffer.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

/// Split a helper listing into its path records, rejecting a stream whose
/// terminator is missing or whose count disagrees: a short read must fail the
/// capture instead of silently dropping matches.
fn listed_paths(listing: &[u8]) -> Result<Vec<&[u8]>, BackendError> {
    let truncated = || BackendError::InvalidSpec("output listing is truncated".to_string());
    let body = listing.strip_suffix(&[0]).ok_or_else(truncated)?;
    let mut records: Vec<&[u8]> = body.split(|byte| *byte == 0).collect();
    let count = records.pop().ok_or_else(truncated)?;
    if records.pop() != Some(&b""[..]) {
        return Err(truncated());
    }
    let count = std::str::from_utf8(count)
        .ok()
        .and_then(|count| count.parse::<usize>().ok())
        .ok_or_else(truncated)?;
    if count != records.len() || records.iter().any(|path| path.is_empty()) {
        return Err(BackendError::InvalidSpec(
            "output listing is inconsistent".to_string(),
        ));
    }
    Ok(records)
}

/// Listed paths the pattern selects. A path that is not UTF-8 cannot be
/// addressed as an output, so it is skipped instead of failing the capture.
pub(super) fn select_listed(
    listing: &[u8],
    glob: &OutputMatcher,
) -> Result<Vec<String>, BackendError> {
    let mut matched = Vec::new();
    for path in listed_paths(listing)? {
        let Ok(path) = std::str::from_utf8(path) else {
            tracing::warn!(
                path = %String::from_utf8_lossy(path),
                "skipping output path that is not UTF-8"
            );
            continue;
        };
        if !glob.is_match(path) {
            continue;
        }
        if matched.len() >= MAX_OUTPUT_MATCHES {
            return Err(BackendError::InvalidSpec(
                "pattern matches too many files".to_string(),
            ));
        }
        matched.push(path.to_string());
    }
    matched.sort();
    Ok(matched)
}

pub(super) type RangeBody = Pin<Box<dyn AsyncRead + Send>>;
pub(super) type ExecJoin = Pin<Box<dyn Future<Output = Result<(), BackendError>> + Send>>;

/// Read the file size the fetch helper writes first. A torn read reports the exec
/// status, which holds its real cause.
pub(super) async fn read_size(
    path: &str,
    reader: &mut RangeBody,
    join: ExecJoin,
) -> Result<(u64, ExecJoin), BackendError> {
    let mut size = [0u8; 8];
    if let Err(error) = reader.read_exact(&mut size).await {
        return Err(match joined_error(join, io_error(error)).await {
            // The task has ended, so a later fetch finds the same workspace.
            BackendError::NotFound(_) => BackendError::InvalidSpec(format!(
                "output path `{path}` does not exist or is no regular file"
            )),
            error => error,
        });
    }
    // No file reaches 64 PiB; an older helper starts with a tar path instead of a size.
    if size[0] != 0 {
        return Err(BackendError::InvalidSpec(
            "the fetch helper sent no file size; deploy the helper image of this release".into(),
        ));
    }
    Ok((u64::from_be_bytes(size), join))
}

/// Send `size` bytes range by range: `first` reads from offset 0 and `open` starts
/// the exec of a later range. A dropped range resumes at its last received byte.
pub(super) async fn stream_ranges<O, F>(
    path: &str,
    size: u64,
    first: (RangeBody, ExecJoin),
    mut open: O,
    tx: mpsc::Sender<Result<Bytes, BackendError>>,
) where
    O: FnMut((u64, u64)) -> F,
    F: Future<Output = Result<(u64, RangeBody, ExecJoin), BackendError>>,
{
    let mut offset = 0;
    let mut tries = 0;
    let mut current = Some(first);
    let mut buffer = vec![0u8; 64 * 1024];
    // A resumed range keeps its end, so a link that drops midway still finishes it.
    let mut end = FETCH_RANGE_BYTES.min(size);
    while offset < size {
        if offset >= end {
            end = offset.saturating_add(FETCH_RANGE_BYTES).min(size);
        }
        let started = offset;
        let opened = match current.take() {
            Some(exec) => Ok(exec),
            None => match open((offset, end - offset)).await {
                Ok((found, ..)) if found != size => {
                    let changed = format!("output {path} changed from {size} to {found} bytes");
                    let _ = tx.send(Err(BackendError::Conflict(changed))).await;
                    return;
                }
                Ok((_, reader, join)) => Ok((reader, join)),
                Err(error) => Err(error),
            },
        };
        let failure = match opened {
            Ok((mut reader, join)) => {
                match read_range(&mut reader, &mut offset, end, &tx, &mut buffer).await {
                    Ok(true) => {
                        // Every byte of the range arrived, so a lost exec status costs nothing.
                        if let Err(error) = join.await {
                            tracing::warn!(%error, "fetch exec status lost after a full range");
                        }
                        tries = 0;
                        continue;
                    }
                    Ok(false) => return,
                    Err(error) => {
                        drop(reader);
                        joined_error(join, error).await
                    }
                }
            }
            Err(error) => error,
        };
        // Only a try that moved no byte counts toward the limit.
        tries = match offset > started {
            true => 0,
            false => tries + 1,
        };
        if tries >= RANGE_TRIES || !failure.retryable() {
            let message =
                format!("output {path} failed at byte {offset} after {tries} tries: {failure}");
            let error = if failure.retryable() {
                BackendError::Api(message)
            } else {
                BackendError::InvalidSpec(message)
            };
            let _ = tx.send(Err(error)).await;
            return;
        }
        tracing::debug!(%failure, offset, "fetch range dropped; resuming");
    }
}

/// Send the bytes up to `end`, advancing `offset` per chunk. `Ok(false)` means the
/// receiver is gone.
async fn read_range(
    reader: &mut RangeBody,
    offset: &mut u64,
    end: u64,
    tx: &mpsc::Sender<Result<Bytes, BackendError>>,
    buffer: &mut [u8],
) -> Result<bool, BackendError> {
    while *offset < end {
        let limit = usize::try_from(end - *offset)
            .unwrap_or(usize::MAX)
            .min(buffer.len());
        let read = tokio::time::timeout(EXEC_JOIN_TIMEOUT, reader.read(&mut buffer[..limit]))
            .await
            .map_err(|_| BackendError::Timeout("fetch exec stalled".to_string()))?
            .map_err(io_error)?;
        if read == 0 {
            return Err(BackendError::Api(format!(
                "fetch exec ended at byte {offset} of a range ending at {end}"
            )));
        }
        if tx
            .send(Ok(Bytes::copy_from_slice(&buffer[..read])))
            .await
            .is_err()
        {
            return Ok(false);
        }
        *offset += read as u64;
    }
    let mut sink = tokio::io::sink();
    let _ = tokio::time::timeout(EXEC_JOIN_TIMEOUT, tokio::io::copy(reader, &mut sink)).await;
    Ok(true)
}

/// kube-rs reports a websocket failure or an unexpected close as a plain EOF or IO
/// error, so the real cause survives only in the exec status. `fallback` is reported
/// when the status itself is clean.
async fn joined_error(
    join: impl Future<Output = Result<(), BackendError>>,
    fallback: BackendError,
) -> BackendError {
    join.await.err().unwrap_or(fallback)
}

async fn join_exec(mut attached: kube::api::AttachedProcess) -> Result<(), BackendError> {
    let status = attached.take_status().ok_or_else(|| {
        BackendError::Api("Kubernetes exec status stream is unavailable".to_string())
    })?;
    let joined = async {
        attached.join().await.map_err(remote_error)?;
        status
            .await
            .ok_or_else(|| BackendError::Api("Kubernetes exec returned no status".to_string()))
    };
    // A helper that stops writing must not hold the capture open forever.
    let status = tokio::time::timeout(EXEC_JOIN_TIMEOUT, joined)
        .await
        .map_err(|_| BackendError::Timeout("Kubernetes exec did not finish".to_string()))??;
    exec_result(status)
}

/// `NotFound` stands for an output the fetch helper did not find, `InvalidSpec` for a folder the
/// list helper found too large, any other failure for the exec.
pub(super) fn exec_result(status: Status) -> Result<(), BackendError> {
    if status.status.as_deref() == Some("Success") {
        return Ok(());
    }
    let mut causes = (status.details.iter()).flat_map(|details| details.causes.iter().flatten());
    let code = causes.find(|cause| cause.reason.as_deref() == Some("ExitCode"));
    let code = code.and_then(|cause| cause.message.as_deref());
    let message =
        (status.message.or(status.reason)).unwrap_or_else(|| "Kubernetes exec failed".to_string());
    Err(match code {
        Some(MISSING_OUTPUT) => BackendError::NotFound(message),
        Some(LISTING_LIMIT) => BackendError::InvalidSpec(format!(
            "the output folder holds more than {MAX_OUTPUT_MATCHES} files or {} MiB of file names",
            MAX_LISTING_BYTES >> 20
        )),
        Some(UNREADABLE_OUTPUT) => BackendError::InvalidSpec(
            "a result folder or file cannot be read, as its permissions forbid it".to_string(),
        ),
        _ => BackendError::Api(message),
    })
}
