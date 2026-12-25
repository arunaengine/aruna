//! Collects the log lines a closure writes on its own thread.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::io::{Read, Seek};
use std::sync::Arc;

/// Runs `run` and returns every log line it wrote.
pub fn logged(run: impl FnOnce()) -> String {
    let file = Arc::new(tempfile::tempfile().expect("log file"));
    let subscriber = tracing_subscriber::fmt()
        .with_ansi(false)
        .with_writer(file.clone())
        .finish();
    tracing::subscriber::with_default(subscriber, run);
    let (mut file, mut logs) = (file.as_ref(), String::new());
    file.rewind().expect("log file");
    file.read_to_string(&mut logs).expect("log lines");
    logs
}
