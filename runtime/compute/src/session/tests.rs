//! Tests session helper line reading, cell admission limits and output truncation.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::*;
use aruna_core::compute::session::{MAX_CELL_OUTPUTS, MAX_RING_EVENTS, TRUNCATED_NOTICE};
use serde_json::json;

fn config(idle_after_ms: u64) -> SessionConfig {
    SessionConfig {
        job_id: "01JJRSTVWXYZ0123456789ABCD".to_string(),
        public_job_id: "01JJRSTVWXYZ0123456789ABCE".to_string(),
        runtime: "python-notebook".to_string(),
        workspace_bucket: "lab-data".to_string(),
        executor_node_id: "node-1".to_string(),
        idle_after_ms,
        credential_expires_ms: 42,
    }
}

#[tokio::test(start_paused = true)]
async fn reads_helper_lines() {
    let mut reader = BufReader::with_capacity(2, b"\nfirst\nlast".as_slice());
    let mut line = vec![b'x'];
    for (expected, count) in [
        (b"".as_slice(), 1),
        (b"first".as_slice(), 5),
        (b"last".as_slice(), 4),
        (b"".as_slice(), 0),
    ] {
        assert_eq!(read_line(&mut reader, &mut line).await.unwrap(), count);
        assert_eq!(line, expected);
    }
}

#[tokio::test(start_paused = true)]
async fn bounds_helper_lines() {
    for bytes in [MAX_HELPER_BYTES, MAX_HELPER_BYTES + 1] {
        let mut input = vec![b'x'; bytes];
        input.extend_from_slice(b"\nnext\n");
        let mut reader = BufReader::with_capacity(input.len(), input.as_slice());
        let mut line = Vec::new();
        let result = read_line(&mut reader, &mut line).await;
        if bytes > MAX_HELPER_BYTES {
            assert!(result.is_err());
        } else {
            assert_eq!(result.unwrap(), bytes);
            assert_eq!(line.len(), bytes);
            assert_eq!(read_line(&mut reader, &mut line).await.unwrap(), 4);
            assert_eq!(line, b"next");
        }
    }
}

#[tokio::test(start_paused = true)]
async fn exposes_public_id() {
    let registry = Arc::new(SessionRegistry::new());
    let config = config(600_000);
    let (session, _channel) = registry.open_detached(config.clone());
    assert!(registry.get(&config.job_id).is_some());
    assert_eq!(session.snapshot().job_id, config.public_job_id);
    session.announce();
    let (events, _) = session.subscribe_all();
    let data: serde_json::Value = serde_json::from_str(&events.last().unwrap().data).unwrap();
    assert_eq!(data["job_id"], config.public_job_id);
}

#[tokio::test(start_paused = true)]
async fn ended_session_stays() {
    let registry = Arc::new(SessionRegistry::new());
    let config = config(600_000);
    let (session, _channel) = registry.open_detached(config.clone());
    session.end(EndReason::Ended);
    assert!(registry.get(&config.job_id).is_some());
    registry.close(&session);
    assert!(registry.get(&config.job_id).is_none());
}

#[tokio::test(start_paused = true)]
async fn replacement_survives_close() {
    // An attempt that ended is replaced under the same job id; the old
    // attempt's cleanup must not drop the replacement.
    let registry = Arc::new(SessionRegistry::new());
    let config = config(600_000);
    let (first, _first_channel) = registry.open_detached(config.clone());
    first.end(EndReason::Ended);
    let (second, _second_channel) = registry.open_detached(config.clone());
    assert!(!Arc::ptr_eq(&first, &second));
    assert!(Arc::ptr_eq(&registry.get(&config.job_id).unwrap(), &second));

    registry.close(&first);
    let registered = registry
        .get(&config.job_id)
        .expect("the replacement stays registered");
    assert!(Arc::ptr_eq(&registered, &second));

    registry.close(&second);
    assert!(registry.get(&config.job_id).is_none());
}

/// A session the kernel already reported ready for, with its request channel
/// kept open so submits are accepted.
fn ready(idle_after_ms: u64) -> (Arc<Session>, TestChannel) {
    let registry = Arc::new(SessionRegistry::new());
    let (session, channel) = registry.open_detached(config(idle_after_ms));
    session.apply(HelperEvent::Kernel {
        state: "idle".to_string(),
    });
    (session, channel)
}

#[tokio::test(start_paused = true)]
async fn rejected_requests_preserve() {
    for closed in [false, true] {
        let (session, channel) = ready(600_000);
        session.submit_cell("queued", "1").unwrap();
        if closed {
            drop(channel);
        } else {
            while session
                .requests
                .try_send(HelperRequest::Interrupt { id: 1 })
                .is_ok()
            {}
        }
        let before = session.snapshot();
        assert_eq!(
            session.submit_cell("refused", "2"),
            Err(SessionError::TooMany)
        );
        assert_eq!(session.interrupt(), Err(SessionError::TooMany));
        let after = session.snapshot();
        assert_eq!(after.last_event_id, before.last_event_id);
        assert_eq!(after.cells.len(), 1);
        assert_eq!(after.cells[0].cell_id, "queued");
        assert_eq!(after.cells[0].state, CellPhase::Queued);
        assert_eq!(session.lock().queue.len(), 1);
        assert_eq!(session.lock().submits.len(), 1);
    }
}

#[tokio::test(start_paused = true)]
async fn refuses_while_starting() {
    let registry = Arc::new(SessionRegistry::new());
    let (session, _channel) = registry.open_detached(config(600_000));
    assert_eq!(session.submit_cell("c1", "1"), Err(SessionError::Starting));
}

#[tokio::test(start_paused = true)]
async fn refuses_after_end() {
    let (session, _channel) = ready(600_000);
    session.end(EndReason::Ended);
    assert_eq!(session.submit_cell("c1", "1"), Err(SessionError::Ended));
    assert_eq!(session.snapshot().state, SessionPhase::Ended);
    assert_eq!(session.snapshot().ended, Some(EndReason::Ended));
}

#[tokio::test(start_paused = true)]
async fn refuses_bad_id() {
    // A cell id is 1 to 64 characters of A-Z, a-z, 0-9, _ and -.
    let (session, _channel) = ready(600_000);
    assert_eq!(session.submit_cell("", "1"), Err(SessionError::CellId));
    assert_eq!(session.submit_cell("a b", "1"), Err(SessionError::CellId));
    assert_eq!(
        session.submit_cell(&"c".repeat(MAX_ID_LEN + 1), "1"),
        Err(SessionError::CellId)
    );
}

#[tokio::test(start_paused = true)]
async fn refuses_large_code() {
    let (session, _channel) = ready(600_000);
    let code = "x".repeat(MAX_CELL_BYTES + 1);
    assert_eq!(
        session.submit_cell("c1", &code),
        Err(SessionError::CodeTooLarge)
    );
}

#[tokio::test(start_paused = true)]
async fn refuses_busy_cell() {
    let (session, _channel) = ready(600_000);
    session.submit_cell("c1", "1").expect("first submit");
    assert_eq!(
        session.submit_cell("c1", "2"),
        Err(SessionError::CellBusy("c1".to_string()))
    );
}

#[tokio::test(start_paused = true)]
async fn limits_submit_burst() {
    let (session, _channel) = ready(600_000);
    for index in 0..MAX_SUBMITS {
        session
            .submit_cell(&format!("c{index}"), "1")
            .expect("burst submit");
    }
    assert_eq!(session.submit_cell("late", "1"), Err(SessionError::TooMany));
    tokio::time::advance(SUBMIT_WINDOW).await;
    session.submit_cell("late", "1").expect("window moved on");
}

#[tokio::test(start_paused = true)]
async fn limits_queue_depth() {
    let (session, _channel) = ready(600_000);
    let mut accepted = 0;
    while accepted < MAX_QUEUED_CELLS {
        for index in 0..MAX_SUBMITS.min(MAX_QUEUED_CELLS - accepted) {
            session
                .submit_cell(&format!("c{}", accepted + index), "1")
                .expect("queued submit");
        }
        accepted += MAX_SUBMITS.min(MAX_QUEUED_CELLS - accepted);
        tokio::time::advance(SUBMIT_WINDOW).await;
    }
    assert_eq!(session.submit_cell("over", "1"), Err(SessionError::TooMany));
}

#[tokio::test(start_paused = true)]
async fn interrupt_drops_queue() {
    let (session, _channel) = ready(600_000);
    session.submit_cell("c1", "1").expect("submit");
    session.submit_cell("c2", "2").expect("submit");
    session.interrupt().expect("interrupt");
    let states: Vec<CellPhase> = session
        .snapshot()
        .cells
        .into_iter()
        .map(|cell| cell.state)
        .collect();
    assert_eq!(states, vec![CellPhase::Interrupted, CellPhase::Interrupted]);
}

#[tokio::test(start_paused = true)]
async fn truncates_cell_output() {
    // One runaway cell may fill its budget once and is then silent.
    let (session, _channel) = ready(600_000);
    session.submit_cell("c1", "1").expect("submit");
    for _ in 0..(MAX_CELL_OUTPUTS + 4) {
        session.apply(HelperEvent::Output {
            cell_id: "c1".to_string(),
            output: json!({"output_type": "stream", "name": "stdout", "text": "x"}),
        });
    }
    let (backlog, _receiver) = session.subscribe(0).expect("fresh ring resumes");
    let notices = backlog
        .iter()
        .filter(|event| event.data.contains(TRUNCATED_NOTICE))
        .count();
    let outputs = backlog
        .iter()
        .filter(|event| event.kind == EventKind::Output)
        .count();
    assert_eq!(notices, 1);
    assert_eq!(outputs, MAX_CELL_OUTPUTS + 1);
}

#[tokio::test(start_paused = true)]
async fn rerun_resets_output() {
    let (session, _channel) = ready(600_000);
    session.submit_cell("c1", "first").unwrap();
    session.apply(HelperEvent::Output {
        cell_id: "c1".to_string(),
        output: json!({"output_type": "stream", "name": "stdout", "text": "x".repeat(1024 * 1024)}),
    });
    session.apply(HelperEvent::Cell {
        cell_id: "c1".to_string(),
        state: "done".to_string(),
        execution_count: Some(1),
    });
    let after = session.snapshot().last_event_id;
    session.submit_cell("c1", "second").unwrap();
    let cell = &session.snapshot().cells[0];
    assert_eq!(cell.execution_count, None);
    assert_eq!(cell.started_at_ms, None);
    assert_eq!(cell.finished_at_ms, None);
    session.apply(HelperEvent::Output {
        cell_id: "c1".to_string(),
        output: json!({"output_type": "stream", "name": "stdout", "text": "second"}),
    });
    assert_eq!(session.cell_outputs("c1", after).1[0]["text"], "second");
}

#[tokio::test(start_paused = true)]
async fn resumes_and_gaps() {
    // A recent resume point replays; one the ring dropped reports a gap.
    let (session, _channel) = ready(600_000);
    session.submit_cell("c1", "1").expect("submit");
    let last = session.snapshot().last_event_id;
    session.apply(HelperEvent::Kernel {
        state: "busy".to_string(),
    });
    let (backlog, _receiver) = session.subscribe(last).expect("resume");
    assert_eq!(backlog[0].kind, EventKind::Kernel);
    assert_eq!(backlog[1].kind, EventKind::Session);

    for index in 0..MAX_RING_EVENTS {
        session.apply(HelperEvent::Kernel {
            state: format!("busy{index}"),
        });
    }
    assert!(session.subscribe(1).is_err());
}

#[tokio::test(start_paused = true)]
async fn kernel_death_ends() {
    let (session, _channel) = ready(600_000);
    session.apply(HelperEvent::Kernel {
        state: "dead".to_string(),
    });
    assert_eq!(session.snapshot().ended, Some(EndReason::KernelExit));
}

#[tokio::test(start_paused = true)]
async fn idle_timeout_ends() {
    // Virtual time only: the wait must be the configured one, not a sleep.
    let start = Instant::now();
    let (session, _channel) = ready(60_000);
    assert_eq!(session.finished().await, EndReason::Idle);
    assert!(Instant::now().duration_since(start) >= Duration::from_millis(60_000));
}

#[tokio::test(start_paused = true)]
async fn submit_resets_idle() {
    let (session, _channel) = ready(60_000);
    let before = session.lock().idle_deadline;
    tokio::time::advance(Duration::from_millis(30_000)).await;
    session.submit_cell("c1", "1").expect("submit");
    assert!(session.lock().idle_deadline > before);
}

/// Reports the kernel's state and the state of one cell, as the helper does.
fn report_work(session: &Session, kernel: &str, cell: &str) {
    session.apply(HelperEvent::Kernel {
        state: kernel.to_string(),
    });
    session.apply(HelperEvent::Cell {
        cell_id: "c1".to_string(),
        state: cell.to_string(),
        execution_count: None,
    });
}

#[tokio::test(start_paused = true)]
async fn running_cell_stays() {
    // A cell may run longer than the idle wait, which starts in full once the cell ended.
    let (session, _channel) = ready(60_000);
    session.submit_cell("c1", "1").expect("submit");
    report_work(&session, "busy", "running");
    let running = timeout(Duration::from_secs(100), session.finished()).await;
    assert!(running.is_err(), "ended while the cell ran: {running:?}");

    report_work(&session, "idle", "done");
    let stopped = Instant::now();
    assert_eq!(session.finished().await, EndReason::Idle);
    assert!(stopped.elapsed() >= Duration::from_secs(60));
}

#[tokio::test(start_paused = true)]
async fn queued_cell_stays() {
    let (session, _channel) = ready(60_000);
    session.submit_cell("c1", "1").expect("submit");
    let queued = timeout(Duration::from_secs(100), session.finished()).await;
    assert!(queued.is_err(), "ended with a queued cell: {queued:?}");
}

#[tokio::test(start_paused = true)]
async fn busy_kernel_stays() {
    // After a node restart the new session knows no cells, only that the kernel computes.
    let (session, _channel) = ready(60_000);
    session.apply(HelperEvent::Kernel {
        state: "busy".to_string(),
    });
    let busy = timeout(Duration::from_secs(100), session.finished()).await;
    assert!(busy.is_err(), "ended while the kernel computed: {busy:?}");
}

#[tokio::test(start_paused = true)]
async fn refuses_escaping_path() {
    // A scratch path stays inside the working directory.
    assert_eq!(scratch_path("/etc/passwd"), Err(SessionError::Path));
    assert_eq!(scratch_path("a/../../b"), Err(SessionError::Path));
    assert_eq!(scratch_path(""), Ok(".".to_string()));
    assert_eq!(scratch_path("data/out"), Ok("data/out".to_string()));
}

#[tokio::test(start_paused = true)]
async fn announces_credential_refresh() {
    // A refreshed credential expiry reaches the client as its own frame.
    let (session, _channel) = ready(600_000);
    session.credential_renewed(99);
    assert_eq!(session.snapshot().credential_expires_ms, 99);
    let (backlog, _receiver) = session.subscribe(0).expect("resume");
    assert!(
        backlog
            .iter()
            .any(|event| event.kind == EventKind::Credential)
    );
}

#[tokio::test(start_paused = true)]
async fn records_touched_objects() {
    // The report lists what the session's own credential used, once each.
    let (session, _channel) = ready(600_000);
    let object = TouchedObject {
        bucket: "lab-data".to_string(),
        key: "data/reads.fastq".to_string(),
        operation: "read".to_string(),
    };
    session.record_touched(object.clone());
    session.record_touched(object.clone());
    assert_eq!(session.touched(), vec![object.clone()]);
    for file in 0..2_000 {
        session.record_touched(TouchedObject {
            key: format!("data/{file}.fastq"),
            ..object.clone()
        });
    }
    assert_eq!(session.touched().len(), 2_001);
}

#[tokio::test(start_paused = true)]
async fn reopening_starts_again() {
    // A lost channel puts the session back into starting, not a stale ready.
    let (session, _channel) = ready(600_000);
    assert_eq!(session.snapshot().state, SessionPhase::Ready);
    session.reopening();
    assert_eq!(session.snapshot().state, SessionPhase::Starting);
}

/// Polls `future` once, without waiting.
async fn poll_once<F: Future + Unpin>(future: &mut F) -> std::task::Poll<F::Output> {
    std::future::poll_fn(|cx| std::task::Poll::Ready(std::pin::Pin::new(&mut *future).poll(cx)))
        .await
}

#[tokio::test(start_paused = true)]
async fn dropped_ask_cleans() {
    // A caller that stops waiting leaves no pending reply behind.
    let (session, _channel) = ready(600_000);
    let mut asked = Box::pin(session.list_scratch("data"));
    assert!(poll_once(&mut asked).await.is_pending());
    assert_eq!(session.replies.lock().unwrap().len(), 1);
    drop(asked);
    assert!(session.replies.lock().unwrap().is_empty());
}

#[tokio::test(start_paused = true)]
async fn end_wakes_ask() {
    // Ending the session answers a waiting ask at once instead of after its reply timeout.
    let (session, _channel) = ready(600_000);
    let mut asked = Box::pin(session.read_scratch("data/out", 0, 16));
    assert!(poll_once(&mut asked).await.is_pending());
    session.end(EndReason::Ended);
    let woken = poll_once(&mut asked).await;
    assert!(matches!(
        woken,
        std::task::Poll::Ready(Err(SessionError::NoReply))
    ));
    assert!(session.replies.lock().unwrap().is_empty());
}

#[tokio::test(start_paused = true)]
async fn end_unblocks_send() {
    // An ask stuck on a full request queue returns once the session ends.
    let (session, _channel) = ready(600_000);
    let mut id = 0;
    while session
        .requests
        .try_send(HelperRequest::Status { id })
        .is_ok()
    {
        id += 1;
    }
    let mut asked = Box::pin(session.list_scratch("data"));
    assert!(poll_once(&mut asked).await.is_pending());
    session.end(EndReason::Ended);
    let woken = poll_once(&mut asked).await;
    assert!(matches!(
        woken,
        std::task::Poll::Ready(Err(SessionError::Ended))
    ));
}
