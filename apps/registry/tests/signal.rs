//! Tests that the registry logs startup by default and exits cleanly on SIGTERM.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

#![cfg(unix)]

use std::io::Read;
use std::net::TcpListener;
use std::process::{Child, Command, Stdio};
use std::time::Duration;

use aruna_clock::testing::poll_until;

struct ChildGuard(Child);

impl Drop for ChildGuard {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

#[tokio::test]
async fn exits_on_sigterm() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    drop(listener);
    let dir = tempfile::tempdir().unwrap();
    // Read at run time: a shell around the compiler drops a variable with a hyphen in its name.
    let names = ["NEXTEST_BIN_EXE", "CARGO_BIN_EXE"].map(|kind| format!("{kind}_aruna-registry"));
    let registry = names.iter().find_map(std::env::var_os);
    let child = Command::new(registry.expect("the path of the registry"))
        .env("ARUNA_REGISTRY_LISTEN", addr.to_string())
        .env("ARUNA_REGISTRY_DATA", dir.path())
        .env_remove("RUST_LOG")
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("start registry");
    let mut guard = ChildGuard(child);

    let client = reqwest::Client::new();
    let url = format!("http://{addr}/v1/realms");
    let ready = poll_until(Duration::from_secs(30), async || {
        client
            .get(&url)
            .send()
            .await
            .ok()
            .filter(|res| res.status().is_success())
    })
    .await;
    assert!(ready.is_some(), "registry did not answer on {url}");

    let pid = guard.0.id().to_string();
    let killed = Command::new("kill")
        .args(["-TERM", &pid])
        .status()
        .expect("send SIGTERM");
    assert!(killed.success(), "kill -TERM failed");

    let exited = poll_until(Duration::from_secs(15), async || {
        guard.0.try_wait().expect("poll registry")
    })
    .await;
    let status = exited.expect("registry did not exit after SIGTERM");
    let mut logs = String::new();
    if let Some(mut out) = guard.0.stdout.take() {
        out.read_to_string(&mut logs).unwrap();
    }
    assert_eq!(status.code(), Some(0), "status: {status}, logs: {logs}");
    assert!(logs.contains("Registry listening"), "logs: {logs}");
}
