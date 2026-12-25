//! The `aruna query-worker` process: it reports its build, takes one request on its control
//! pipe, answers it and exits, also when the node closes the pipe.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::io::{Read, Write};
use std::time::Duration;

use aruna_core::query::QueryError;

use crate::frames::{
    BUILD_ID, FrameError, Hello, WorkerReply, WorkerRequest, read_frame, write_frame,
};

/// The argument the node re-executes itself with.
pub const WORKER_COMMAND: &str = "query-worker";

/// Exit codes of a worker that could not answer.
const EXIT_PIPE: i32 = 2;
const EXIT_ORPHANED: i32 = 3;
const EXIT_RUNTIME: i32 = 4;
/// The watchdog's own code: an abort is also how a panic ends the worker.
pub(crate) const EXIT_MEMORY: i32 = 5;

/// How often the watchdog samples the resident size.
const WATCH_INTERVAL: Duration = Duration::from_millis(100);

/// Runs the worker on this process's standard input and output; returns the exit code.
pub fn run() -> i32 {
    raise_oom_score();
    let mut output = std::io::stdout().lock();
    if write_frame(
        &mut output,
        &Hello {
            build: BUILD_ID.to_string(),
        },
    )
    .is_err()
    {
        return EXIT_PIPE;
    }
    let request: WorkerRequest = match read_frame(&mut std::io::stdin().lock()) {
        Ok(request) => request,
        Err(_) => return EXIT_PIPE,
    };
    // The node holds the pipe open until it has the answer; its end means nobody waits.
    std::thread::spawn(|| {
        let mut rest = [0u8; 64];
        loop {
            match std::io::stdin().read(&mut rest) {
                Ok(0) | Err(_) => std::process::exit(EXIT_ORPHANED),
                Ok(_) => {}
            }
        }
    });
    // The first look comes before any work: another thread's exit would race a short answer.
    let limit = request.limits.resident_bytes;
    end_oversized(limit);
    std::thread::spawn(move || watch_resident(limit));
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build();
    let Ok(runtime) = runtime else {
        return EXIT_RUNTIME;
    };
    let reply: WorkerReply = runtime.block_on(crate::execute::execute(&request));
    match answer(&mut output, &reply) {
        Ok(()) => 0,
        Err(_) => EXIT_PIPE,
    }
}

/// Sends `reply`; nothing of one too large for a frame went out, so the reason follows instead.
fn answer(output: &mut impl Write, reply: &WorkerReply) -> Result<(), FrameError> {
    match write_frame(output, reply) {
        Err(FrameError::TooLarge(_)) => {
            let reason = "the answer is too large; ask for fewer rows or store the result";
            let reply: WorkerReply = Err(QueryError::Failed(reason.to_string()));
            write_frame(output, &reply)
        }
        sent => sent,
    }
}

/// Ends the worker before its resident size passes `limit`, so an oversized query ends only
/// itself. Where the size cannot be read, the memory pool and the supervisor deadline remain.
fn watch_resident(limit: u64) {
    loop {
        std::thread::sleep(WATCH_INTERVAL);
        end_oversized(limit);
    }
}

fn end_oversized(limit: u64) {
    if resident_bytes().is_some_and(|bytes| bytes > limit) {
        eprintln!("query worker exceeded its resident limit of {limit} bytes");
        std::process::exit(EXIT_MEMORY);
    }
}

#[cfg(target_os = "linux")]
fn resident_bytes() -> Option<u64> {
    let status = std::fs::read_to_string("/proc/self/status").ok()?;
    let line = status.lines().find(|line| line.starts_with("VmRSS:"))?;
    let kibibytes: u64 = line.split_whitespace().nth(1)?.parse().ok()?;
    Some(kibibytes.saturating_mul(1024))
}

#[cfg(not(target_os = "linux"))]
fn resident_bytes() -> Option<u64> {
    None
}

/// Makes the kernel's out-of-memory killer pick a worker before the node.
fn raise_oom_score() {
    #[cfg(target_os = "linux")]
    {
        let _ = std::fs::write("/proc/self/oom_score_adj", "1000");
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::frames::MAX_FRAME;

    #[test]
    fn large_answers_refused() {
        // The node gets a reason instead of an ended pipe, which reads as a missing worker.
        let large = Err(QueryError::Failed("x".repeat(MAX_FRAME as usize)));
        let mut pipe = Vec::new();
        answer(&mut pipe, &large).unwrap();
        let reply: WorkerReply = read_frame(&mut pipe.as_slice()).unwrap();
        assert!(matches!(reply, Err(QueryError::Failed(reason)) if reason.contains("too large")));
    }
}
