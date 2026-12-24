//! Tests automation journal matching, self-loop suppression, kept-event replay and chain depth.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use aruna_core::applet::record::{SubmissionReceipt, submission_key};
use aruna_core::automation::firing::TriggerPayload;
use aruna_core::automation::record::{Lifecycle, PauseReason, Trigger};
use aruna_core::automation::rules::Condition;
use aruna_core::automation::scope::Limits;
use aruna_core::keyspaces::{APPLETS_KEYSPACE, WORKFLOW_RUN_KEYSPACE};
use aruna_core::plugin_runs::SourceEvent;
use aruna_core::structs::execution::workflow_run::{AutomationOrigin, RunState, run_key};
use aruna_core::structs::storage::blob::group_permission_path;
use aruna_runner::driver::drive;
use ulid::Ulid;

use super::firing_reads::ListEventsOperation;
use super::flow_tests::Env;
use super::matcher::{MatchCursor, MatchEventsOperation};
use super::reads::LoadAutoOperation;
use super::start::StartEventsOperation;

#[tokio::test]
async fn matcher_and_replay() {
    let env = Env::new().await;
    let applet_id = Ulid::from_bytes([50; 16]);
    let wf_id = Ulid::from_bytes([60; 16]);
    let mut spec = env.base_spec();
    spec.triggers = vec![
        Trigger::DataUploaded {
            bucket: "raw".into(),
            prefix: "in/".into(),
            pattern: Some("*.csv".into()),
        },
        Trigger::AppletSubmission {
            applet_id: Some(applet_id),
        },
        Trigger::RunFinished {
            workflow_id: wf_id,
            status: None,
            applet_id: None,
        },
    ];
    spec.scope.allow_outside_input = true;
    spec.scope.limits = Limits {
        max_chain_depth: Some(1),
        ..Limits::default()
    };
    spec.scope.allow_outside_input = true;
    let auto = env.create_active(spec).await;

    // Self-upload is skipped; matching user upload fires once; cursor prevents duplicates.
    let loc = (env.realm, env.group, env.node);
    let own = SourceEvent::data_uploaded(
        loc,
        ("raw", "in/a.csv"),
        Ulid::from_bytes([71; 16]),
        auto.account,
        10,
    );
    let ext = SourceEvent::data_uploaded(
        loc,
        ("raw", "in/b.csv"),
        Ulid::from_bytes([72; 16]),
        Some(env.owner.user_id),
        11,
    );
    env.journal(&own).await;
    env.journal(&ext).await;
    let rep = drive(MatchEventsOperation::new(env.realm), &env.ctx)
        .await
        .unwrap();
    assert_eq!((rep.scanned, rep.fired, rep.kept), (2, 1, 0));
    let again = drive(MatchEventsOperation::new(env.realm), &env.ctx)
        .await
        .unwrap();
    assert_eq!((again.scanned, again.fired), (0, 0));

    // Applet submission while applets switch is off gets kept, then replayed once enabled.
    env.set_features(true, false).await;
    let sub_id = Ulid::from_bytes([80; 16]);
    let receipt = SubmissionReceipt {
        applet_id,
        version_id: sub_id,
        pseudonym: "vis-1".into(),
        guest: true,
        outside_input: true,
        bucket: "uploads".into(),
        key: "in/vis-1/sub.json".into(),
        files: Vec::new(),
        created_at_ms: 12,
    };
    env.write_row(
        APPLETS_KEYSPACE,
        submission_key(applet_id, sub_id),
        receipt.to_bytes().unwrap(),
    )
    .await;
    let path = group_permission_path(env.realm, env.group, env.node);
    let sub_ev =
        SourceEvent::applet_submission(env.group, path.clone(), (applet_id, sub_id), None, 12);
    env.journal(&sub_ev).await;
    let rep2 = drive(MatchEventsOperation::new(env.realm), &env.ctx)
        .await
        .unwrap();
    assert_eq!((rep2.fired, rep2.kept), (0, 1));
    let kept = drive(
        ListEventsOperation::new(&env.owner, auto.automation_id, env.node, 10),
        &env.ctx,
    )
    .await
    .unwrap();
    assert_eq!(kept.len(), 1);
    assert_eq!(kept[0].reason, "applets_disabled");
    for n in 1..=105 {
        let mut row = kept[0].clone();
        row.event_id = Ulid::from(n);
        env.write_row(
            aruna_core::keyspaces::AUTOMATIONS_KEYSPACE,
            aruna_core::automation::keys::kept_key(auto.automation_id, row.event_id),
            row.to_bytes().unwrap(),
        )
        .await;
    }
    let first = drive(
        ListEventsOperation::new(&env.owner, auto.automation_id, env.node, 100).window(None),
        &env.ctx,
    )
    .await
    .unwrap();
    assert_eq!(first.len(), 101);
    let last = first[99].event_id;
    let second = drive(
        ListEventsOperation::new(&env.owner, auto.automation_id, env.node, 100).window(Some(last)),
        &env.ctx,
    )
    .await
    .unwrap();
    assert_eq!(second.first().unwrap().event_id, first[100].event_id);
    assert_eq!(second.len(), 6);
    env.set_features(true, true).await;
    let replayed = drive(
        StartEventsOperation::new(
            &env.owner,
            auto.automation_id,
            env.node,
            vec![kept[0].event_id],
        ),
        &env.ctx,
    )
    .await
    .unwrap();
    assert_eq!(replayed.len(), 1);
    assert!(matches!(
        &replayed[0].trigger,
        TriggerPayload::AppletSubmission { pseudonym, .. } if pseudonym == "vis-1"
    ));

    // Self-origin RunFinished is skipped; cross-automation chain-depth overflow auto-pauses.
    let self_run_id = Ulid::from_bytes([89; 16]);
    let self_origin = AutomationOrigin {
        automation_id: auto.automation_id,
        firing_id: Ulid::from_bytes([91; 16]),
        stage: "run".into(),
        applet_id: None,
        visitor: None,
        outside_input: false,
        depth: 0,
    };
    let self_run = env.sample_run(self_run_id, wf_id, RunState::Succeeded, Some(self_origin));
    env.write_row(
        WORKFLOW_RUN_KEYSPACE,
        run_key(self_run_id),
        self_run.to_bytes().unwrap(),
    )
    .await;
    let self_fin = SourceEvent::run_finished(
        (env.group, path.clone()),
        (wf_id, self_run_id),
        "succeeded",
        env.owner.user_id,
        13,
    );
    env.journal(&self_fin).await;
    let rep_self = drive(MatchEventsOperation::new(env.realm), &env.ctx)
        .await
        .unwrap();
    assert_eq!((rep_self.fired, rep_self.paused), (0, 0));

    let run_id = Ulid::from_bytes([90; 16]);
    let origin = AutomationOrigin {
        automation_id: Ulid::from_bytes([92; 16]),
        firing_id: Ulid::from_bytes([93; 16]),
        stage: "run".into(),
        applet_id: None,
        visitor: None,
        outside_input: false,
        depth: 1,
    };
    let run = env.sample_run(run_id, wf_id, RunState::Succeeded, Some(origin));
    env.write_row(
        WORKFLOW_RUN_KEYSPACE,
        run_key(run_id),
        run.to_bytes().unwrap(),
    )
    .await;
    let fin = SourceEvent::run_finished(
        (env.group, path),
        (wf_id, run_id),
        "succeeded",
        env.owner.user_id,
        14,
    );
    env.journal(&fin).await;
    let rep3 = drive(MatchEventsOperation::new(env.realm), &env.ctx)
        .await
        .unwrap();
    assert_eq!(rep3.paused, 1);
    let paused = drive(LoadAutoOperation::new(auto.automation_id), &env.ctx)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(paused.lifecycle, Lifecycle::Paused);
    assert_eq!(paused.pause_reason, Some(PauseReason::ChainDepth));
}

#[tokio::test]
async fn out_of_order() {
    use aruna_core::structs::execution::workflow_run::AppletOrigin;
    use aruna_core::structs::identity::features::Feature;
    use std::collections::BTreeSet;

    let env = Env::new().await;
    let applet_id = Ulid::from_bytes([51; 16]);
    let wf_id = Ulid::from_bytes([61; 16]);
    let mut spec = env.base_spec();
    spec.triggers = vec![
        Trigger::DataUploaded {
            bucket: "raw".into(),
            prefix: "in/".into(),
            pattern: Some("*.csv".into()),
        },
        Trigger::RunFinished {
            workflow_id: wf_id,
            status: Some(aruna_core::automation::record::RunStatus::Succeeded),
            applet_id: Some(applet_id),
        },
    ];
    spec.scope.allow_outside_input = true;
    let auto = env.create_active(spec).await;
    let loc = (env.realm, env.group, env.node);

    // Later-stamped event commits and is matched first; slower earlier event still matches.
    let later = SourceEvent::data_uploaded(
        loc,
        ("raw", "in/late.csv"),
        Ulid::from_bytes([73; 16]),
        Some(env.owner.user_id),
        200,
    );
    env.journal(&later).await;
    let rep1 = drive(MatchEventsOperation::new(env.realm), &env.ctx)
        .await
        .unwrap();
    assert_eq!((rep1.scanned, rep1.fired), (1, 1));

    let earlier = SourceEvent::data_uploaded(
        loc,
        ("raw", "in/early.csv"),
        Ulid::from_bytes([74; 16]),
        Some(env.owner.user_id),
        100,
    );
    env.journal(&earlier).await;
    let rep2 = drive(MatchEventsOperation::new(env.realm), &env.ctx)
        .await
        .unwrap();
    assert_eq!((rep2.scanned, rep2.fired), (1, 1));

    // Node-disabled Automations keeps events even when realm enables Automations.
    let blocked = SourceEvent::data_uploaded(
        loc,
        ("raw", "in/disabled.csv"),
        Ulid::from_bytes([75; 16]),
        Some(env.owner.user_id),
        300,
    );
    env.journal(&blocked).await;
    let disabled = BTreeSet::from([Feature::Automations]);
    let rep3 = drive(
        MatchEventsOperation::new(env.realm).with_disabled_features(disabled),
        &env.ctx,
    )
    .await
    .unwrap();
    assert_eq!((rep3.fired, rep3.kept), (0, 1));

    // Duplicate IDs and repeat replay requests resolve idempotently to the same firing.
    let kept = drive(
        ListEventsOperation::new(&env.owner, auto.automation_id, env.node, 10),
        &env.ctx,
    )
    .await
    .unwrap();
    assert_eq!(kept.len(), 1);
    let eid = kept[0].event_id;
    let first = drive(
        StartEventsOperation::new(&env.owner, auto.automation_id, env.node, vec![eid, eid]),
        &env.ctx,
    )
    .await
    .unwrap();
    assert_eq!(first.len(), 1);
    let again = drive(
        StartEventsOperation::new(&env.owner, auto.automation_id, env.node, vec![eid]),
        &env.ctx,
    )
    .await
    .unwrap();
    assert_eq!(again.len(), 1);
    assert_eq!(again[0].firing_id, first[0].firing_id);

    // Retry of an already-replayed event succeeds even after the automation is paused.
    use super::change::AutomationChange;
    use super::lifecycle::ChangeAutomationOperation;
    use aruna_core::automation::record::PauseReason;

    drive(
        ChangeAutomationOperation::new(
            &env.owner,
            (auto.automation_id, None),
            AutomationChange::Pause(PauseReason::Owner),
            env.node,
        ),
        &env.ctx,
    )
    .await
    .unwrap();
    let paused_retry = drive(
        StartEventsOperation::new(&env.owner, auto.automation_id, env.node, vec![eid]),
        &env.ctx,
    )
    .await
    .unwrap();
    assert_eq!(paused_retry.len(), 1);
    assert_eq!(paused_retry[0].firing_id, first[0].firing_id);
    drive(
        ChangeAutomationOperation::new(
            &env.owner,
            (auto.automation_id, None),
            AutomationChange::Resume,
            env.node,
        ),
        &env.ctx,
    )
    .await
    .unwrap();

    // Journal admission rejects events whose trigger was removed in a newer revision.
    let mut edited_spec = auto.spec.clone();
    edited_spec
        .triggers
        .retain(|t| !matches!(t, Trigger::DataUploaded { .. }));
    let edited = drive(
        ChangeAutomationOperation::new(
            &env.owner,
            (auto.automation_id, None),
            AutomationChange::Update {
                name: None,
                description: None,
                spec: Some(edited_spec),
                workflow_id: None,
            },
            env.node,
        ),
        &env.ctx,
    )
    .await
    .unwrap();
    assert!(edited.revision > auto.revision);
    let stale = drive(
        super::admit::AdmitFiringOp::journal(
            auto.automation_id,
            Ulid::from_bytes([87; 16]),
            "data_uploaded/stale".into(),
            Some(env.owner.user_id),
            TriggerPayload::DataUploaded {
                bucket: "raw".into(),
                key: "in/late.csv".into(),
                version_id: Ulid::from_bytes([86; 16]),
                path: "/p".into(),
                size_bytes: Some(10),
            },
            edited.updated_at_ms,
        ),
        &env.ctx,
    )
    .await
    .unwrap();
    assert_eq!(stale, super::admit::AdmitOutcome::Unmatched);

    // Lowering max_chain_depth in a newer revision returns ChainDepth (not Unmatched) and pauses.
    let mut lowered_spec = edited.spec.clone();
    lowered_spec.scope.limits.max_chain_depth = Some(1);
    let lowered = drive(
        ChangeAutomationOperation::new(
            &env.owner,
            (auto.automation_id, Some(edited.revision)),
            AutomationChange::Update {
                name: None,
                description: None,
                spec: Some(lowered_spec),
                workflow_id: None,
            },
            env.node,
        ),
        &env.ctx,
    )
    .await
    .unwrap();
    assert!(lowered.revision > edited.revision);
    let depth_hit = drive(
        super::admit::AdmitFiringOp::journal(
            auto.automation_id,
            Ulid::from_bytes([85; 16]),
            "run_finished/depth-hit".into(),
            Some(env.owner.user_id),
            TriggerPayload::RunFinished {
                workflow_id: wf_id,
                run_id: Ulid::from_bytes([84; 16]),
                status: aruna_core::automation::record::RunStatus::Succeeded,
                outputs: Vec::new(),
                applet_id: Some(applet_id),
                visitor: None,
                outside_input: false,
                depth: 1,
            },
            lowered.updated_at_ms,
        ),
        &env.ctx,
    )
    .await
    .unwrap();
    assert_eq!(depth_hit, super::admit::AdmitOutcome::ChainDepth);
    // Restore higher chain depth for the direct applet run_finished check below.
    let mut restored_spec = lowered.spec.clone();
    restored_spec.scope.limits.max_chain_depth = Some(3);
    let staged_up = drive(
        ChangeAutomationOperation::new(
            &env.owner,
            (auto.automation_id, Some(lowered.revision)),
            AutomationChange::Update {
                name: None,
                description: None,
                spec: Some(restored_spec),
                workflow_id: None,
            },
            env.node,
        ),
        &env.ctx,
    )
    .await
    .unwrap();
    drive(
        ChangeAutomationOperation::new(
            &env.owner,
            (auto.automation_id, Some(staged_up.revision)),
            AutomationChange::Approve,
            env.node,
        ),
        &env.ctx,
    )
    .await
    .unwrap();

    // Direct applet workflow run matches applet-filtered run_finished and propagates outside_input.
    let direct_id = Ulid::from_bytes([88; 16]);
    let mut direct_run = env.sample_run(direct_id, wf_id, RunState::Succeeded, None);
    direct_run.applet = Some(AppletOrigin {
        applet_id,
        outside_input: true,
        visitor: None,
    });
    env.write_row(
        WORKFLOW_RUN_KEYSPACE,
        run_key(direct_id),
        direct_run.to_bytes().unwrap(),
    )
    .await;
    let path = group_permission_path(env.realm, env.group, env.node);
    let fin = SourceEvent::run_finished(
        (env.group, path),
        (wf_id, direct_id),
        "succeeded",
        env.owner.user_id,
        400,
    );
    env.journal(&fin).await;
    let rep4 = drive(MatchEventsOperation::new(env.realm), &env.ctx)
        .await
        .unwrap();
    assert_eq!(rep4.fired, 1);
    let firings = drive(
        super::firing_reads::ListFiringsOperation::new(
            &env.owner,
            (None, Some(auto.automation_id)),
            None,
            env.node,
            None,
            10,
        ),
        &env.ctx,
    )
    .await
    .unwrap();
    assert!(firings.items.iter().any(|f| matches!(
        &f.trigger,
        TriggerPayload::RunFinished {
            run_id,
            applet_id: Some(aid),
            outside_input: true,
            ..
        } if *run_id == direct_id && *aid == applet_id
    )));
}

#[tokio::test]
async fn advances_with_cursor() {
    use aruna_core::plugin_runs::AUTO_PENDING_ROW;

    let env = Env::new().await;
    let mut spec = env.base_spec();
    spec.triggers = vec![Trigger::DataUploaded {
        bucket: "raw".into(),
        prefix: "in/".into(),
        pattern: None,
    }];
    let _auto = env.create_active(spec).await;
    let loc = (env.realm, env.group, env.node);
    let first_event = SourceEvent::data_uploaded(
        loc,
        ("raw", "in/first.csv"),
        Ulid::from_bytes([91; 16]),
        Some(env.owner.user_id),
        100,
    );
    let second_event = SourceEvent::data_uploaded(
        loc,
        ("raw", "in/second.csv"),
        Ulid::from_bytes([92; 16]),
        Some(env.owner.user_id),
        200,
    );
    env.journal(&first_event).await;
    env.journal(&second_event).await;

    let (rows, _) = drive(
        crate::plugins::journal::journal_page(AUTO_PENDING_ROW, None, 10),
        &env.ctx,
    )
    .await
    .unwrap();
    assert_eq!(rows.len(), 2);
    let cursor = MatchCursor {
        after: rows[0].0.clone(),
        end_key: rows[1].0.clone(),
    };
    let resumed = drive(
        MatchEventsOperation::new(env.realm).with_cursor(Some(cursor)),
        &env.ctx,
    )
    .await
    .unwrap();
    assert_eq!((resumed.scanned, resumed.fired), (1, 1));
    assert_eq!(resumed.next_cursor, None);

    // Wrapping to a fresh sweep picks up the earlier pending row.
    let wrapped = drive(MatchEventsOperation::new(env.realm), &env.ctx)
        .await
        .unwrap();
    assert_eq!((wrapped.scanned, wrapped.fired), (1, 1));
    assert_eq!(wrapped.next_cursor, None);
}

#[tokio::test]
async fn deleted_run_fires() {
    use aruna_core::keyspaces::EVENT_JOURNAL_KEYSPACE;
    use aruna_core::plugin_runs::{AUTO_PENDING_ROW, FINISHED_RUN_ROW};
    use aruna_core::structs::execution::workflow_run::RunFile;

    use crate::workflows::runs::cancel::DeleteRunOperation;
    use crate::workflows::runs::{ChangeRunOperation, RunChange};

    let env = Env::new().await;
    let wf_id = Ulid::from_bytes([63; 16]);
    let mut spec = env.base_spec();
    spec.triggers = vec![Trigger::RunFinished {
        workflow_id: wf_id,
        status: None,
        applet_id: None,
    }];
    let auto = env.create_active(spec).await;
    let run_id = Ulid::from_bytes([64; 16]);
    let mut run = env.sample_run(run_id, wf_id, RunState::Running, None);
    run.outputs.push(RunFile {
        name: "result.csv".into(),
        bucket: Some("out".into()),
        key: Some("result.csv".into()),
        version_id: None,
        node_id: None,
        size: Some(3),
        digest: None,
    });
    env.write_row(
        WORKFLOW_RUN_KEYSPACE,
        run_key(run_id),
        run.to_bytes().unwrap(),
    )
    .await;
    let finish = RunChange::State {
        state: RunState::Succeeded,
        error: None,
    };
    drive(ChangeRunOperation::new(run_id, vec![finish]), &env.ctx)
        .await
        .unwrap();

    // Deleting the run from history before matching keeps its completion trigger.
    drive(DeleteRunOperation::new(&env.owner, run_id), &env.ctx)
        .await
        .unwrap();
    assert!(
        env.read_row(WORKFLOW_RUN_KEYSPACE, &run_key(run_id))
            .await
            .is_none()
    );
    let report = drive(MatchEventsOperation::new(env.realm), &env.ctx)
        .await
        .unwrap();
    assert_eq!(report.fired, 1);
    let firings = drive(
        super::firing_reads::ListFiringsOperation::new(
            &env.owner,
            (None, Some(auto.automation_id)),
            None,
            env.node,
            None,
            10,
        ),
        &env.ctx,
    )
    .await
    .unwrap();
    assert!(firings.items.iter().any(|f| matches!(
        &f.trigger,
        TriggerPayload::RunFinished { run_id: fired, outputs, .. }
            if *fired == run_id && outputs.len() == 1 && outputs[0].name == "result.csv"
    )));
    let left = env.scan_rows(EVENT_JOURNAL_KEYSPACE).await;
    assert!(
        !left
            .iter()
            .any(|(key, _)| [AUTO_PENDING_ROW, FINISHED_RUN_ROW].contains(&key[0]))
    );
}

#[tokio::test]
async fn keeps_started_replay() {
    use super::AutomationError;
    use aruna_core::automation::keys::kept_key;
    use aruna_core::automation::record::KeptEvent;
    use aruna_core::keyspaces::AUTOMATIONS_KEYSPACE;

    let env = Env::new().await;
    let mut spec = env.base_spec();
    spec.triggers = vec![Trigger::DataUploaded {
        bucket: "raw".into(),
        prefix: "in/".into(),
        pattern: None,
    }];
    spec.conditions.items = vec![Condition::File {
        pattern: None,
        min_bytes: Some(10),
        max_bytes: None,
    }];
    spec.scope.limits.max_active_firings = Some(1);
    let auto = env.create_active(spec).await;

    let loc = (env.realm, env.group, env.node);
    let path = group_permission_path(env.realm, env.group, env.node);
    let mut ids = Vec::new();
    for (seed, name, size) in [
        (101u8, "in/a.csv", 12),
        (102u8, "in/b.csv", 12),
        (103u8, "in/tiny.csv", 1),
    ] {
        let event_id = Ulid::from_bytes([seed; 16]);
        let version_id = Ulid::from_bytes([seed + 10; 16]);
        let kept = KeptEvent {
            event_id,
            automation_id: auto.automation_id,
            event: SourceEvent::data_uploaded(
                loc,
                ("raw", name),
                version_id,
                Some(env.owner.user_id),
                u64::from(seed),
            ),
            reason: "rate_limited".into(),
            kept_at_ms: u64::from(seed),
            payload: TriggerPayload::DataUploaded {
                bucket: "raw".into(),
                key: name.into(),
                version_id,
                path: format!("{path}/raw/{name}"),
                size_bytes: Some(size),
            },
        };
        env.write_row(
            AUTOMATIONS_KEYSPACE,
            kept_key(auto.automation_id, event_id),
            kept.to_bytes().unwrap(),
        )
        .await;
        ids.push(event_id);
    }

    let started = drive(
        StartEventsOperation::new(&env.owner, auto.automation_id, env.node, ids[..2].to_vec()),
        &env.ctx,
    )
    .await
    .unwrap();
    assert_eq!(started.len(), 1);
    let remaining = drive(
        ListEventsOperation::new(&env.owner, auto.automation_id, env.node, 10),
        &env.ctx,
    )
    .await
    .unwrap();
    let remaining: Vec<_> = remaining.iter().map(|kept| kept.event_id).collect();
    assert_eq!(remaining, [ids[2], ids[1]]);
    // An event whose conditions fail starts nothing, so the refusal of the next one stays.
    let blocked = drive(
        StartEventsOperation::new(
            &env.owner,
            auto.automation_id,
            env.node,
            vec![ids[2], ids[1]],
        ),
        &env.ctx,
    )
    .await;
    assert!(matches!(blocked, Err(AutomationError::Limited { .. })));
}
