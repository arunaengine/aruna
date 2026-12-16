//! Maps SMB commands and NTSTATUS codes to metric labels and times each request once.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use aruna_core::metrics::{SmbMetrics, StatusClass};
use tokio::time::Instant;

use crate::dispatch::Reply;
use crate::server::Fatal;
use crate::status;
use crate::wire::Command;

/// `STATUS_TOO_MANY_OPENED_FILES`, the answer at the open limit of a connection. The shared
/// status table does not hold it yet, so it stays private here.
const TOO_MANY_FILES: u32 = 0xC000_011F;

/// Records one request when dropped, so a request whose future is dropped before an
/// answer still counts once, as cancelled.
pub(crate) struct RequestTimer<'a> {
    metrics: &'a SmbMetrics,
    command: &'static str,
    started: Instant,
    class: StatusClass,
}

impl<'a> RequestTimer<'a> {
    pub(crate) fn start(metrics: &'a SmbMetrics, code: u16) -> Self {
        Self {
            metrics,
            command: command_label(code),
            started: Instant::now(),
            class: StatusClass::Cancelled,
        }
    }

    /// Records the status of `reply` and hands the reply back.
    pub(crate) fn finish(mut self, reply: Reply) -> Reply {
        self.class = status_class(reply.status);
        reply
    }

    /// Like `finish`; a refusal that closes the connection counts as a client error, the rare
    /// failed random source of the server included.
    pub(crate) fn settle(mut self, result: Result<Reply, Fatal>) -> Result<Reply, Fatal> {
        self.class = match &result {
            Ok(reply) => status_class(reply.status),
            Err(_) => StatusClass::ClientError,
        };
        result
    }
}

impl Drop for RequestTimer<'_> {
    fn drop(&mut self) {
        let elapsed = self.started.elapsed();
        self.metrics
            .record_request(self.command, self.class, elapsed);
    }
}

/// Counts a SESSION_SETUP that opened or refused a session. A leg that asks for more
/// processing decides nothing yet; a closed connection is mostly the handshake rate limit.
pub(crate) fn record_session(metrics: &SmbMetrics, setup: &Result<Reply, Fatal>) {
    let outcome = match setup {
        Ok(reply) => match reply.status {
            status::MORE_PROCESSING => return,
            status::SUCCESS => "opened",
            status::LOGON_FAILURE => "bad_credentials",
            status::INVALID_PARAMETER => "invalid_request",
            status::NOT_SUPPORTED | status::REQUEST_NOT_ACCEPTED => "unsupported",
            status::USER_SESSION_DELETED => "unknown_session",
            status::INSUFFICIENT_RESOURCES => "retry_later",
            _ => "server_error",
        },
        Err(_) => "closed",
    };
    metrics.record_session(outcome);
}

/// The label of a command code; a code outside SMB2 is `unknown`.
fn command_label(code: u16) -> &'static str {
    let Some(command) = Command::from_code(code) else {
        return "unknown";
    };
    match command {
        Command::Negotiate => "negotiate",
        Command::SessionSetup => "session_setup",
        Command::Logoff => "logoff",
        Command::TreeConnect => "tree_connect",
        Command::TreeDisconnect => "tree_disconnect",
        Command::Create => "create",
        Command::Close => "close",
        Command::Flush => "flush",
        Command::Read => "read",
        Command::Write => "write",
        Command::Lock => "lock",
        Command::Ioctl => "ioctl",
        Command::Cancel => "cancel",
        Command::Echo => "echo",
        Command::QueryDirectory => "query_directory",
        Command::ChangeNotify => "change_notify",
        Command::QueryInfo => "query_info",
        Command::SetInfo => "set_info",
        Command::OplockBreak => "oplock_break",
    }
}

fn status_class(code: u32) -> StatusClass {
    match code {
        status::CANCELLED => StatusClass::Cancelled,
        status::ACCESS_DENIED
        | status::LOGON_FAILURE
        | status::PRIVILEGE_NOT_HELD
        | status::NETWORK_SESSION_EXPIRED => StatusClass::AccessDenied,
        status::INTERNAL_ERROR | status::DISK_FULL => StatusClass::ServerError,
        // A work slot, the backend or an open, tree or session limit is full; the client tries
        // again. Session binding, which the server does not offer, also gets REQUEST_NOT_ACCEPTED.
        status::INSUFFICIENT_RESOURCES | status::REQUEST_NOT_ACCEPTED | TOO_MANY_FILES => {
            StatusClass::RetryLater
        }
        // The middle leg of a session setup asks for more processing by design.
        status::MORE_PROCESSING => StatusClass::Success,
        other if status::is_error(other) => StatusClass::ClientError,
        _ => StatusClass::Success,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use aruna_core::metrics::NodeMetrics;
    use std::time::Duration;

    fn registered() -> (NodeMetrics, SmbMetrics) {
        let node = NodeMetrics::new();
        let metrics = SmbMetrics::default();
        metrics.register(&node);
        (node, metrics)
    }

    fn has_line(body: &str, line: &str) -> bool {
        body.lines().any(|row| row == line)
    }

    // Paused time makes every duration exact, so the sums are fixed numbers.
    #[tokio::test(start_paused = true)]
    async fn requests_by_status() {
        let (node, metrics) = registered();
        let read = Command::Read.code();
        let timer = RequestTimer::start(&metrics, read);
        tokio::time::advance(Duration::from_millis(250)).await;
        timer.finish(Reply::ok(Vec::new()));
        let timer = RequestTimer::start(&metrics, read);
        tokio::time::advance(Duration::from_millis(500)).await;
        timer.finish(Reply::fail(status::ACCESS_DENIED));
        drop(RequestTimer::start(&metrics, Command::Create.code()));
        RequestTimer::start(&metrics, 0x99).finish(Reply::fail(status::INVALID_PARAMETER));
        RequestTimer::start(&metrics, Command::Write.code())
            .finish(Reply::fail(status::INSUFFICIENT_RESOURCES));
        let negotiate = RequestTimer::start(&metrics, Command::Negotiate.code());
        assert!(negotiate.settle(Err(Fatal("second NEGOTIATE"))).is_err());

        let body = node.render();
        for line in [
            "aruna_smb_requests_total{command=\"read\",status=\"success\"} 1",
            "aruna_smb_requests_total{command=\"read\",status=\"access_denied\"} 1",
            "aruna_smb_requests_total{command=\"create\",status=\"cancelled\"} 1",
            "aruna_smb_requests_total{command=\"unknown\",status=\"client_error\"} 1",
            "aruna_smb_requests_total{command=\"negotiate\",status=\"client_error\"} 1",
            "aruna_smb_requests_total{command=\"write\",status=\"retry_later\"} 1",
            "aruna_smb_request_duration_seconds_sum{command=\"read\"} 0.75",
            "aruna_smb_request_duration_seconds_count{command=\"read\"} 2",
            "aruna_smb_request_duration_seconds_bucket{le=\"0.25\",command=\"read\"} 1",
            "aruna_smb_request_duration_seconds_bucket{le=\"0.5\",command=\"read\"} 2",
        ] {
            assert!(has_line(&body, line), "missing {line} in {body}");
        }
    }

    // Every limit answer asks the client to retry; only real faults are server errors.
    #[test]
    fn limits_retry_later() {
        for code in [
            status::INSUFFICIENT_RESOURCES,
            status::REQUEST_NOT_ACCEPTED,
            TOO_MANY_FILES,
        ] {
            assert_eq!(status_class(code), StatusClass::RetryLater, "{code:#x}");
        }
        assert_eq!(
            status_class(status::INTERNAL_ERROR),
            StatusClass::ServerError
        );
        assert_eq!(status_class(status::DISK_FULL), StatusClass::ServerError);
    }

    #[test]
    fn sessions_by_outcome() {
        let (node, metrics) = registered();
        let more = Reply::with(status::MORE_PROCESSING, Vec::new());
        record_session(&metrics, &Ok(more));
        record_session(&metrics, &Ok(Reply::ok(Vec::new())));
        record_session(&metrics, &Ok(Reply::fail(status::LOGON_FAILURE)));
        record_session(&metrics, &Err(Fatal("handshake rate limit")));
        record_session(&metrics, &Ok(Reply::fail(status::INSUFFICIENT_RESOURCES)));

        let body = node.render();
        let mut sessions: Vec<&str> = body
            .lines()
            .filter(|row| row.starts_with("aruna_smb_sessions_total"))
            .collect();
        sessions.sort_unstable();
        assert_eq!(
            sessions,
            [
                "aruna_smb_sessions_total{outcome=\"bad_credentials\"} 1",
                "aruna_smb_sessions_total{outcome=\"closed\"} 1",
                "aruna_smb_sessions_total{outcome=\"opened\"} 1",
                "aruna_smb_sessions_total{outcome=\"retry_later\"} 1",
            ]
        );
    }

    #[test]
    fn connections_follow_slots() {
        let (node, metrics) = registered();
        assert!(has_line(&node.render(), "aruna_smb_connections 0"));
        let first = metrics.open_connection();
        let second = metrics.open_connection();
        assert!(has_line(&node.render(), "aruna_smb_connections 2"));
        drop(first);
        assert!(has_line(&node.render(), "aruna_smb_connections 1"));
        drop(second);
        assert!(has_line(&node.render(), "aruna_smb_connections 0"));
    }
}
