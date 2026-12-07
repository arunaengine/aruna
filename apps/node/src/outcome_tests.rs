//! Tests lifecycle outcomes: exit codes, supervision policies, failure messages and wipe completeness.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::*;

// A start that failed before serving, such as a discard that did not finish, goes on to the
// shutdown at once although every listener is healthy; a start that succeeded keeps waiting.
#[tokio::test]
async fn failed_start_exits() {
    use futures_util::FutureExt;
    let healthy = || Listeners {
        rest: Some(tokio::spawn(std::future::pending())),
        s3: None,
        portal: None,
        session_s3: None,
        smb: None,
        nfs: None,
        https: None,
    };
    let stop = tokio_util::sync::CancellationToken::new();
    let failure = Some("Stale execution state was not discarded".to_string());
    let mut failed = healthy();
    let ended = supervise(&mut failed, None, &stop, failure.clone()).now_or_never();
    assert_eq!(ended, Some(failure));
    let mut serving = healthy();
    assert!(
        supervise(&mut serving, None, &stop, None)
            .now_or_never()
            .is_none()
    );
    for listeners in [failed, serving] {
        listeners.rest.expect("the listener is kept").abort();
    }
}

#[test]
fn supervision_policies() {
    assert_eq!(supervision(Service::Rest), ServiceExit::StopsNode);
    assert_eq!(supervision(Service::S3), ServiceExit::StopsNode);
    assert_eq!(supervision(Service::Portal), ServiceExit::StopsNode);
    assert_eq!(supervision(Service::Https), ServiceExit::StopsNode);
    assert_eq!(supervision(Service::Smb), ServiceExit::StopsNode);
    assert_eq!(supervision(Service::Nfs), ServiceExit::StopsNode);
    assert_eq!(supervision(Service::SessionS3), ServiceExit::ReportedOnly);
    assert_eq!(supervision(Service::Ops), ServiceExit::ReportedOnly);
}

// The real exit path consumes the policy: `StopsNode` decisions carry the
// observed message, `ReportedOnly` decisions keep the node serving.
#[test]
fn exit_follows_policy() {
    for service in [
        Service::Rest,
        Service::S3,
        Service::Portal,
        Service::Smb,
        Service::Nfs,
    ] {
        assert_eq!(
            exit_effect(service, "observed exit"),
            Some("observed exit"),
            "{service:?} must stop the node"
        );
    }
    for service in [Service::SessionS3, Service::Ops] {
        assert_eq!(
            exit_effect(service, "observed exit"),
            None,
            "{service:?} must only be reported"
        );
    }
}

#[test]
fn outcome_exit_codes() {
    assert_eq!(ProcessOutcome::Stopped.exit_code(), None);
    assert_eq!(ProcessOutcome::StartupCancelled.exit_code(), None);
    assert_eq!(
        ProcessOutcome::ServerFailure("rest stopped".to_string()).exit_code(),
        Some(1)
    );
    assert_eq!(ProcessOutcome::StoppedIncomplete.exit_code(), Some(1));
    assert_eq!(
        ProcessOutcome::WipeComplete.exit_code(),
        Some(device_wipe::WIPED_EXIT_CODE)
    );
    assert_eq!(
        ProcessOutcome::WipeIncomplete.exit_code(),
        Some(device_wipe::INCOMPLETE_EXIT_CODE)
    );
}

#[test]
fn server_failure_message() {
    assert_eq!(ProcessOutcome::Stopped.failure(), None);
    assert_eq!(ProcessOutcome::StartupCancelled.failure(), None);
    assert_eq!(ProcessOutcome::WipeComplete.failure(), None);
    assert_eq!(ProcessOutcome::WipeIncomplete.failure(), None);
    assert_eq!(
        ProcessOutcome::ServerFailure("s3 stopped".to_string()).failure(),
        Some("s3 stopped")
    );
}

// A wipe may only claim success when the sequence released every owner and
// the purge left nothing behind; an unfinished owner can still write.
#[test]
fn complete_wipe_required() {
    assert!(wipe_succeeded(true, 0, 0));
    assert!(!wipe_succeeded(false, 0, 0));
    assert!(!wipe_succeeded(true, 1, 0));
    assert!(!wipe_succeeded(true, 0, 1));
}

/// A purge boundary that records every invocation and answers with a fixed
/// failure list, so the decision is exercised without touching a filesystem.
#[derive(Default)]
struct RecordingPurge {
    calls: std::cell::RefCell<Vec<Vec<std::path::PathBuf>>>,
    failures: Vec<std::path::PathBuf>,
}

impl RecordingPurge {
    fn purge(&self, roots: &[std::path::PathBuf]) -> Vec<std::path::PathBuf> {
        self.calls.borrow_mut().push(roots.to_vec());
        self.failures.clone()
    }
}

// An unfinished shutdown must not reach the destructive call: the recorder
// stays empty, the roots are untouched, and the armed intent survives.
#[test]
fn wipe_declined_incomplete() {
    let roots = vec![
        std::path::PathBuf::from("/tmp/aruna-wipe-root-a"),
        std::path::PathBuf::from("/tmp/aruna-wipe-root-b"),
    ];
    let wipe = device_wipe::DeviceWipe::new(roots, Vec::new());
    wipe.arm();

    let purge = RecordingPurge::default();
    let outcome = decide_wipe(&wipe, false, |passed| purge.purge(passed));

    assert_eq!(outcome, ProcessOutcome::WipeIncomplete);
    assert!(
        purge.calls.borrow().is_empty(),
        "an unfinished shutdown must not purge the wipe roots"
    );
    assert!(wipe.is_armed(), "a declined wipe keeps its armed intent");
}

// After a completed sequence the purge runs exactly once with the wipe's
// roots, and the result distinguishes complete erasure from path failures
// and unsupported stores.
#[test]
fn wipe_classified_complete() {
    let roots = vec![
        std::path::PathBuf::from("/tmp/aruna-wipe-root-a"),
        std::path::PathBuf::from("/tmp/aruna-wipe-root-b"),
    ];
    let wipe = device_wipe::DeviceWipe::new(roots.clone(), Vec::new());

    let purge = RecordingPurge::default();
    let outcome = decide_wipe(&wipe, true, |passed| purge.purge(passed));
    assert_eq!(outcome, ProcessOutcome::WipeComplete);
    assert_eq!(
        purge.calls.borrow().as_slice(),
        std::slice::from_ref(&roots),
        "the purge must see the wipe's roots exactly once"
    );

    let purge = RecordingPurge {
        failures: vec![roots[0].clone()],
        ..RecordingPurge::default()
    };
    let outcome = decide_wipe(&wipe, true, |passed| purge.purge(passed));
    assert_eq!(outcome, ProcessOutcome::WipeIncomplete);
    assert_eq!(purge.calls.borrow().len(), 1);

    let unsupported = device_wipe::DeviceWipe::new(roots, vec!["object-store".to_string()]);
    let purge = RecordingPurge::default();
    let outcome = decide_wipe(&unsupported, true, |passed| purge.purge(passed));
    assert_eq!(outcome, ProcessOutcome::WipeIncomplete);
    assert_eq!(purge.calls.borrow().len(), 1);
}
