//! Tests workflow run pruning: expired rows, run row order, caps, bounded scans and resends.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::*;
use crate::workflows::runs::tests::sample_run;
use aruna_core::structs::execution::workflow_run::{
    RunEventRecord, RunState, cache_row, encode_owed, event_key, task_key,
};
use aruna_runner::driver::drive;
use aruna_runner::testing::{memory_context, read_value, scan_prefix, write_value};

fn cache_entry(key: &str, created_at_ms: u64, run_id: Ulid) -> WorkflowCacheRecord {
    WorkflowCacheRecord {
        task_key: key.to_string(),
        scope_namespace: "group:g".to_string(),
        exit_code: 0,
        outputs: Vec::new(),
        stdout_tail: Vec::new(),
        stderr_tail: Vec::new(),
        created_at_ms,
        producer_group_id: Ulid::from_bytes([1; 16]),
        producer_run_id: run_id,
        deterministic: true,
        has_secrets: false,
        storage_rules: Vec::new(),
    }
}

#[tokio::test]
async fn prunes_expired_rows() {
    let ctx = memory_context();
    let store = &ctx.storage_handle;

    let mut old_run = sample_run();
    old_run.run_id = Ulid::from_bytes([1; 16]);
    old_run.state = RunState::Succeeded;
    old_run.finished_at_ms = Some(1_000);
    write_value(
        store,
        WORKFLOW_RUN_KEYSPACE,
        run_key(old_run.run_id),
        old_run.to_bytes().unwrap(),
    )
    .await;
    let event = RunEventRecord {
        seq: 1,
        event_type: "state".into(),
        payload_json: "{}".into(),
    };
    write_value(
        store,
        RUN_EVENT_KEYSPACE,
        event_key(old_run.run_id, 1),
        event.to_bytes().unwrap(),
    )
    .await;
    write_value(
        store,
        WORKFLOW_TASK_KEYSPACE,
        task_key(old_run.run_id, 1),
        b"task".to_vec(),
    )
    .await;

    let mut active_run = sample_run();
    active_run.run_id = Ulid::from_bytes([2; 16]);
    active_run.state = RunState::Running;
    active_run.created_at_ms = 500;
    write_value(
        store,
        WORKFLOW_RUN_KEYSPACE,
        run_key(active_run.run_id),
        active_run.to_bytes().unwrap(),
    )
    .await;

    let mut fresh_run = sample_run();
    fresh_run.run_id = Ulid::from_bytes([3; 16]);
    fresh_run.state = RunState::Failed;
    fresh_run.finished_at_ms = Some(9_500);
    write_value(
        store,
        WORKFLOW_RUN_KEYSPACE,
        run_key(fresh_run.run_id),
        fresh_run.to_bytes().unwrap(),
    )
    .await;

    let old_cache = cache_entry("old", 1_000, old_run.run_id);
    let fresh_cache = cache_entry("fresh", 9_500, fresh_run.run_id);
    write_value(
        store,
        WORKFLOW_CACHE_KEYSPACE,
        cache_row("group:g", "old"),
        old_cache.to_bytes().unwrap(),
    )
    .await;
    write_value(
        store,
        WORKFLOW_CACHE_KEYSPACE,
        cache_row("group:g", "fresh"),
        fresh_cache.to_bytes().unwrap(),
    )
    .await;

    let report = drive(PruneRunsOperation::new(10_000).with_retention(5_000), &ctx)
        .await
        .unwrap();
    assert_eq!(
        report,
        PruneReport {
            runs: 1,
            cache: 1,
            has_more: false,
            next_run_cursor: None,
            next_cache_cursor: None,
        }
    );
    assert!(
        read_value(
            store,
            WORKFLOW_RUN_KEYSPACE,
            run_key(old_run.run_id).to_vec()
        )
        .await
        .is_none()
    );
    assert!(
        scan_prefix(store, RUN_EVENT_KEYSPACE, &run_prefix(old_run.run_id))
            .await
            .is_empty()
    );
    assert!(
        scan_prefix(store, WORKFLOW_TASK_KEYSPACE, &run_prefix(old_run.run_id))
            .await
            .is_empty()
    );
    assert!(
        read_value(
            store,
            WORKFLOW_RUN_KEYSPACE,
            run_key(active_run.run_id).to_vec()
        )
        .await
        .is_some()
    );
    assert!(
        read_value(
            store,
            WORKFLOW_RUN_KEYSPACE,
            run_key(fresh_run.run_id).to_vec()
        )
        .await
        .is_some()
    );
    assert!(
        read_value(
            store,
            WORKFLOW_CACHE_KEYSPACE,
            cache_row("group:g", "old").to_vec()
        )
        .await
        .is_none()
    );
    assert!(
        read_value(
            store,
            WORKFLOW_CACHE_KEYSPACE,
            cache_row("group:g", "fresh").to_vec()
        )
        .await
        .is_some()
    );
}

#[tokio::test]
async fn drops_run_last() {
    use aruna_core::structs::execution::workflow_run::AutomationOrigin;

    // Child keyspaces are scanned/deleted before WORKFLOW_RUN_KEYSPACE is deleted.
    let run_id = Ulid::from_bytes([40; 16]);
    let mut run = sample_run();
    run.run_id = run_id;
    run.state = RunState::Succeeded;
    run.finished_at_ms = Some(100);
    let mut op = PruneRunsOperation::new(10_000).with_retention(1_000);
    op.first().unwrap();
    let next = op
        .next(IoResult::Page {
            rows: vec![(run_key(run_id), run.to_bytes().unwrap().into())],
            next: None,
        })
        .unwrap();
    let mut deleted_spaces = Vec::new();
    let mut task_sent = false;
    let mut step = next;
    for _ in 0..16 {
        match step {
            Next::Call(IoCall::Page { space, .. }) if space == WORKFLOW_CACHE_KEYSPACE => {
                break;
            }
            Next::Call(IoCall::Page { space, .. }) => {
                if space == WORKFLOW_TASK_KEYSPACE && !task_sent {
                    task_sent = true;
                    step = op
                        .next(IoResult::Page {
                            rows: vec![(task_key(run_id, 1), b"t".to_vec().into())],
                            next: None,
                        })
                        .unwrap();
                } else {
                    step = op
                        .next(IoResult::Page {
                            rows: Vec::new(),
                            next: None,
                        })
                        .unwrap();
                }
            }
            Next::Call(IoCall::Delete(keys)) => {
                for (space, _) in &keys {
                    deleted_spaces.push(*space);
                }
                step = op.next(IoResult::Done).unwrap();
            }
            // No delivery row keeps the run.
            Next::Call(IoCall::Read(rows)) => {
                step = op.next(IoResult::Values(vec![None; rows.len()])).unwrap();
            }
            other => panic!("unexpected step: {other:?}"),
        }
    }
    assert_eq!(
        deleted_spaces,
        vec![WORKFLOW_TASK_KEYSPACE, WORKFLOW_RUN_KEYSPACE]
    );

    // An automation child run is retained while its firing's active row still exists.
    let ctx = memory_context();
    let store = &ctx.storage_handle;
    let firing_id = Ulid::from_bytes([41; 16]);
    let auto_id = Ulid::from_bytes([42; 16]);
    run.automation = Some(AutomationOrigin {
        automation_id: auto_id,
        firing_id,
        stage: "run".into(),
        applet_id: None,
        visitor: None,
        outside_input: false,
        depth: 0,
    });
    write_value(
        store,
        WORKFLOW_RUN_KEYSPACE,
        run_key(run_id),
        run.to_bytes().unwrap(),
    )
    .await;
    write_value(
        store,
        AUTOMATION_RUNS_KEYSPACE,
        active_key(firing_id),
        auto_id.to_bytes().to_vec(),
    )
    .await;
    let kept = drive(PruneRunsOperation::new(10_000).with_retention(1_000), &ctx)
        .await
        .unwrap();
    assert_eq!(kept.runs, 0);
    assert!(
        read_value(store, WORKFLOW_RUN_KEYSPACE, run_key(run_id).to_vec())
            .await
            .is_some()
    );

    // Protected child runs do not consume the prune budget before later eligible runs.
    let mut eligible = Vec::new();
    for idx in 0..3u8 {
        let mut protected = sample_run();
        protected.run_id = Ulid::from_bytes([10 + idx; 16]);
        protected.state = RunState::Succeeded;
        protected.finished_at_ms = Some(100);
        let fid = Ulid::from_bytes([20 + idx; 16]);
        protected.automation = Some(AutomationOrigin {
            automation_id: auto_id,
            firing_id: fid,
            stage: "run".into(),
            applet_id: None,
            visitor: None,
            outside_input: false,
            depth: 0,
        });
        write_value(
            store,
            WORKFLOW_RUN_KEYSPACE,
            run_key(protected.run_id),
            protected.to_bytes().unwrap(),
        )
        .await;
        write_value(
            store,
            AUTOMATION_RUNS_KEYSPACE,
            active_key(fid),
            auto_id.to_bytes().to_vec(),
        )
        .await;
    }
    for idx in 0..2u8 {
        let mut free = sample_run();
        free.run_id = Ulid::from_bytes([50 + idx; 16]);
        free.state = RunState::Succeeded;
        free.finished_at_ms = Some(100);
        write_value(
            store,
            WORKFLOW_RUN_KEYSPACE,
            run_key(free.run_id),
            free.to_bytes().unwrap(),
        )
        .await;
        eligible.push(free.run_id);
    }
    let report = drive(
        PruneRunsOperation::new(10_000)
            .with_retention(1_000)
            .with_run_cap(2),
        &ctx,
    )
    .await
    .unwrap();
    assert_eq!(report.runs, 2);
    for id in eligible {
        assert!(
            read_value(store, WORKFLOW_RUN_KEYSPACE, run_key(id).to_vec())
                .await
                .is_none()
        );
    }
}

#[tokio::test]
async fn resumes_across_caps() {
    use aruna_core::structs::execution::workflow_run::AppletOrigin;

    let ctx = memory_context();
    let store = &ctx.storage_handle;
    let applet_id = Ulid::from_bytes([77; 16]);
    let mut run_ids = Vec::new();
    for idx in 0..4u8 {
        let mut run = sample_run();
        run.run_id = Ulid::from_bytes([60 + idx; 16]);
        run.state = RunState::Succeeded;
        run.finished_at_ms = Some(100);
        run.applet = Some(AppletOrigin {
            applet_id,
            outside_input: false,
            visitor: Some("vis-1".into()),
        });
        write_value(
            store,
            WORKFLOW_RUN_KEYSPACE,
            run_key(run.run_id),
            run.to_bytes().unwrap(),
        )
        .await;
        write_value(
            store,
            APPLETS_KEYSPACE,
            run.visitor_index_key().unwrap(),
            Vec::new(),
        )
        .await;
        run_ids.push(run.run_id);
    }
    for idx in 0..3u8 {
        let entry = cache_entry(&format!("k-{idx}"), 100, run_ids[0]);
        write_value(
            store,
            WORKFLOW_CACHE_KEYSPACE,
            cache_row("group:g", &format!("k-{idx}")),
            entry.to_bytes().unwrap(),
        )
        .await;
    }

    let first = drive(
        PruneRunsOperation::new(10_000)
            .with_retention(1_000)
            .with_run_cap(2)
            .with_cache_cap(2),
        &ctx,
    )
    .await
    .unwrap();
    assert_eq!((first.runs, first.cache, first.has_more), (2, 2, true));
    assert!(first.next_run_cursor.is_some());
    assert!(first.next_cache_cursor.is_some());

    let second = drive(
        PruneRunsOperation::new(10_000)
            .with_retention(1_000)
            .with_run_cap(2)
            .with_cache_cap(2)
            .with_cursors(first.next_run_cursor, first.next_cache_cursor),
        &ctx,
    )
    .await
    .unwrap();
    assert_eq!((second.runs, second.cache, second.has_more), (2, 1, false));
    assert!(
        scan_prefix(store, WORKFLOW_RUN_KEYSPACE, &[])
            .await
            .is_empty()
    );
    assert!(scan_prefix(store, APPLETS_KEYSPACE, &[]).await.is_empty());
    assert!(
        scan_prefix(store, WORKFLOW_CACHE_KEYSPACE, &[])
            .await
            .is_empty()
    );
}

#[test]
fn bounds_unexpired_scans() {
    let mut fresh_run = sample_run();
    fresh_run.run_id = Ulid::from_bytes([80; 16]);
    fresh_run.state = RunState::Succeeded;
    fresh_run.finished_at_ms = Some(9_500);
    let run_cursor = Key::from(b"run-page-1".as_slice());
    let cache_cursor = Key::from(b"cache-page-1".as_slice());
    let fresh_cache = cache_entry("fresh", 9_500, fresh_run.run_id);

    let mut pass_one = PruneRunsOperation::new(10_000)
        .with_retention(5_000)
        .with_page_cap(1);
    assert!(matches!(
        pass_one.first(),
        Ok(Next::Call(IoCall::Page { .. }))
    ));
    let next = pass_one
        .next(IoResult::Page {
            rows: vec![(
                run_key(fresh_run.run_id),
                fresh_run.to_bytes().unwrap().into(),
            )],
            next: Some(run_cursor.clone()),
        })
        .unwrap();
    assert!(matches!(
        next,
        Next::Call(IoCall::Page { space, .. }) if space == WORKFLOW_CACHE_KEYSPACE
    ));
    let Next::Done(report_one) = pass_one
        .next(IoResult::Page {
            rows: vec![(
                cache_row("group:g", "fresh"),
                fresh_cache.to_bytes().unwrap().into(),
            )],
            next: Some(cache_cursor.clone()),
        })
        .unwrap()
    else {
        panic!("expected Done after page cap with zero deletions");
    };
    assert_eq!(
        (report_one.runs, report_one.cache, report_one.has_more),
        (0, 0, true)
    );
    assert_eq!(report_one.next_run_cursor, Some(run_cursor));
    assert_eq!(report_one.next_cache_cursor, Some(cache_cursor));

    let mut pass_two = PruneRunsOperation::new(10_000)
        .with_retention(5_000)
        .with_page_cap(1)
        .with_cursors(report_one.next_run_cursor, report_one.next_cache_cursor);
    assert!(matches!(
        pass_two.first(),
        Ok(Next::Call(IoCall::Page { .. }))
    ));
    let next = pass_two
        .next(IoResult::Page {
            rows: Vec::new(),
            next: None,
        })
        .unwrap();
    assert!(matches!(
        next,
        Next::Call(IoCall::Page { space, .. }) if space == WORKFLOW_CACHE_KEYSPACE
    ));
    let Next::Done(report_two) = pass_two
        .next(IoResult::Page {
            rows: Vec::new(),
            next: None,
        })
        .unwrap()
    else {
        panic!("expected Done on second pass");
    };
    assert_eq!(
        (report_two.runs, report_two.cache, report_two.has_more),
        (0, 0, false)
    );
    assert_eq!(report_two.next_run_cursor, None);
    assert_eq!(report_two.next_cache_cursor, None);
}

// A sweep that starts afresh on a serving node first sends owed final run copies again; one that
// goes on from its cursors does not.
#[test]
fn sweep_resends_first() {
    let serving = Some((aruna_ops_identity::testing::node(3), RealmId([5; 32])));
    let mut fresh = PruneRunsOperation::new(10_000).with_serving(serving);
    assert!(matches!(fresh.first(), Ok(Next::Call(IoCall::Child(_)))));
    let resent = aruna_core::calls::ChildOutcome::new(Ok::<_, CatalogError>(()));
    let scan = fresh.next(IoResult::Child(resent)).unwrap();
    let runs = |next: &Next<PruneReport>| matches!(next, Next::Call(IoCall::Page { space, .. }) if *space == WORKFLOW_RUN_KEYSPACE);
    assert!(runs(&scan), "{scan:?}");
    let resumed = PruneRunsOperation::new(10_000).with_serving(serving);
    let mut resumed = resumed.with_cursors(Some(Key::from(vec![1])), None);
    assert!(runs(&resumed.first().unwrap()));
}

// An expired run whose final copy a holder still lacks stays until its delivery row goes; the
// expired run beside it, without a row, is pruned.
#[tokio::test]
async fn keeps_owed_runs() {
    let ctx = memory_context();
    let store = &ctx.storage_handle;
    let (owed, done) = (Ulid::from_bytes([50; 16]), Ulid::from_bytes([51; 16]));
    for run_id in [owed, done] {
        let mut run = sample_run();
        (run.run_id, run.state, run.finished_at_ms) = (run_id, RunState::Succeeded, Some(100));
        let value = run.to_bytes().unwrap();
        write_value(store, WORKFLOW_RUN_KEYSPACE, run_key(run_id), value).await;
    }
    let holders = [aruna_ops_identity::testing::node(7)].into();
    let row = encode_owed(1, &holders);
    write_value(store, RUN_DELIVERY_KEYSPACE, run_key(owed), row).await;
    let prune = PruneRunsOperation::new(10_000).with_retention(1_000);
    assert_eq!(drive(prune, &ctx).await.unwrap().runs, 1);
    let read = |run_id: Ulid| read_value(store, WORKFLOW_RUN_KEYSPACE, run_key(run_id).to_vec());
    assert!(read(owed).await.is_some());
    assert!(read(done).await.is_none());
}
