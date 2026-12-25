//! Tests JSON template escaping, outside inputs, slot caps and cancel or missing recovery.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::{BTreeMap, BTreeSet};

use aruna_core::applet::record::{Access, Applet, SubmissionFile, applet_key};
use aruna_core::automation::firing::{Firing, FiringState, StageState, TriggerPayload};
use aruna_core::automation::keys::{active_key, kept_key};
use aruna_core::automation::record::{
    ACCOUNT_OFF, Automation, KeptEvent, Lifecycle, PauseReason, Spec, Stage, StageKind, Trigger,
    When,
};
use aruna_core::automation::scope::{Audience, Scope};
use aruna_core::calls::{ChildOutcome, IoCall, IoResult, Next};
use aruna_core::effects::StorageEffect;
use aruna_core::job_request::SubmitJobError;
use aruna_core::keyspaces::{
    APPLETS_KEYSPACE, AUTOMATION_INTENTS_KEYSPACE, AUTOMATION_RUNS_KEYSPACE, AUTOMATIONS_KEYSPACE,
    REALM_CONFIG_KEYSPACE, RUN_IDEMPOTENCY_KEYSPACE, USER_KEYSPACE, WORKFLOW_RUN_KEYSPACE,
};
use aruna_core::operation::Operation;
use aruna_core::plugin_runs::SourceEvent;
use aruna_core::structs::execution::job::identity::{JobId, RETENTION_MS};
use aruna_core::structs::execution::job::input::JobPayload;
use aruna_core::structs::execution::job::local::{WorkspaceMode, user_dedup_key};
use aruna_core::structs::execution::workflow_run::{
    RunKeyRecord, RunState, WorkflowRunRecord, WorkflowRunSpec, run_key, run_key_row,
};
use aruna_core::structs::identity::auth::{Actor, AuthContext, Permission};
use aruna_core::structs::identity::features::{Feature, FeatureMode};
use aruna_core::structs::identity::realm::RealmConfigDocument;
use aruna_core::structs::identity::user::User;
use aruna_core::structs::storage::blob::object_permission_path;
use aruna_core::user::id::UserId;
use aruna_core::user::validation::DEACTIVATED_ATTRIBUTE;
use aruna_ops_identity::groups::remove_role::{RemoveGroupConfig, RemoveGroupOperation};
use aruna_ops_identity::users::account_status::{AccountStatusConfig, AccountStatusOperation};
use aruna_runner::driver::drive;
use serde_json::json;
use ulid::Ulid;

use super::change::{AutomationChange, WriteAutoOperation};
use super::check::{CheckAutoOperation, render_trigger_stage};
use super::control::{CancelFiringOperation, ResolveStageOperation};
use super::copy_stage::{call_intent, stage_intent_id};
use super::firing_reads::GetFiringOperation;
use super::flow_tests::Env;
use super::lifecycle::ChangeAutomationOperation;
use super::run_stage::{StartStageRun, parse_inputs, render_json, run_idempotency_key};
use super::runner::StepFiringsOperation;
use super::start::{StartEventsOperation, StartManualOperation, new_firing_rows};
use super::upkeep::AutoUpkeepOperation;
use super::{AutomationAccessOperation, AutomationError, Need, automation_auth_for};
use crate::applets::AppletError;
use crate::jobs::store::mutation_error::JobMutationError;
use crate::jobs::submit::SubmitJobSpec;
use crate::jobs::submit::local::{DedupJobOperation, SubmitLocalOperation};
use crate::plugins::intents::{IntentRecord, IntentState, intent_key, settled_row_in};
use crate::workflows::CatalogError;
use crate::workflows::runs::admit::{ReconcileRunOperation, ReconciledRun};
use crate::workflows::runs::cancel::CancelRunOperation;
use crate::workflows::runs::data::ObjectAccessOperation;

fn run_spec(wf_id: Ulid) -> Spec {
    let stage = Stage {
        name: "run".into(),
        needs: Some(vec![]),
        when: When::Passed,
        kind: StageKind::Run {
            workflow_id: wf_id,
            version: 1,
            values_json: r#"{"file": "{{trigger.filename}}", "note": "k={{trigger.key}}"}"#.into(),
            inputs_json: Some(
                r#"{"reads": {"bucket": "{{trigger.bucket}}", "key": "{{trigger.key}}", "version_id": "{{trigger.version_id}}"}}"#
                    .into(),
            ),
            output_bucket: Some("out".into()),
            output_prefix: Some("runs".into()),
            placement_site: None,
            secrets: BTreeMap::new(),
            provenance_crate: false,
        },
    };
    let mut spec = Spec {
        triggers: vec![Trigger::Manual { form_json: None }],
        conditions: Default::default(),
        stages: vec![stage],
        scope: Scope {
            workflows: vec![(wf_id, 1)],
            ..Scope::default()
        },
    };
    spec.scope.limits.max_concurrent_workflows = Some(1);
    spec
}

pub(super) fn manual_firing(
    id: Ulid,
    auto: &aruna_core::automation::record::Automation,
    spec: &Spec,
    env: &Env,
    at: u64,
) -> Firing {
    Firing::new(
        id,
        auto.automation_id,
        auto.group_id,
        auto.revision,
        spec,
        TriggerPayload::Manual {
            values_json: "{}".into(),
            actor: env.owner.user_id,
        },
        at,
    )
}

async fn write_firing(env: &Env, firing: &Firing) {
    for (ks, k, v) in new_firing_rows(firing).unwrap() {
        env.write_row(ks, k, v).await;
    }
}

async fn seed_job_control(env: &Env) {
    let mut cfg = RealmConfigDocument::default_for_realm(env.realm, Vec::new());
    cfg.seed_default_placement();
    cfg.seed_job_control(env.node, 0);
    let on = FeatureMode::Scoped {
        default: true,
        groups: BTreeMap::new(),
    };
    cfg.features.insert(Feature::Automations, on.clone());
    cfg.features.insert(Feature::Applets, on);
    env.write_row(
        REALM_CONFIG_KEYSPACE,
        env.realm.as_bytes().to_vec(),
        cfg.to_bytes(&env.actor()).unwrap(),
    )
    .await;
}

#[tokio::test]
async fn renders_json_templates() {
    let env = Env::new().await;
    let wf_id = Ulid::from_bytes([63; 16]);
    let spec = run_spec(wf_id);
    let auto = env.create_active(spec.clone()).await;

    let ver = Ulid::from_parts(20, 1);
    let quoted = TriggerPayload::DataUploaded {
        bucket: "raw".into(),
        key: "dir/a\"b\\c\nd.csv".into(),
        version_id: ver,
        path: "/p".into(),
        size_bytes: Some(5),
    };
    let qf = Firing::new(
        Ulid::from_bytes([104; 16]),
        auto.automation_id,
        auto.group_id,
        auto.revision,
        &spec,
        quoted,
        10,
    );
    let rendered = render_json(r#"{"name": "{{trigger.filename}}"}"#, &qf).unwrap();
    assert_eq!(rendered["name"], "a\"b\\c\nd.csv");

    let manual_f = Firing::new(
        Ulid::from_bytes([115; 16]),
        auto.automation_id,
        auto.group_id,
        auto.revision,
        &spec,
        TriggerPayload::Manual {
            values_json: r#"{"sample": "{{trigger.key}}", "count": 7}"#.into(),
            actor: env.owner.user_id,
        },
        10,
    );
    let whole = render_json("{{trigger.values}}", &manual_f).unwrap();
    assert_eq!(whole["sample"], "{{trigger.key}}");
    assert_eq!(whole["count"], 7);
    let num = render_json(r#"{"sz": {{trigger.size_bytes}}}"#, &qf).unwrap();
    assert_eq!(num["sz"], 5);
    assert!(StartStageRun::new(auto.clone(), qf.clone(), 0, (env.node, env.realm)).is_ok());

    let mut bad_spec = spec.clone();
    if let StageKind::Run { inputs_json, .. } = &mut bad_spec.stages[0].kind {
        *inputs_json =
            Some(r#"{"reads": {"bucket": "raw", "key": "x", "version_id": "bad"}}"#.into());
    }
    let bad_f = Firing::new(
        Ulid::from_bytes([105; 16]),
        auto.automation_id,
        auto.group_id,
        auto.revision,
        &bad_spec,
        qf.trigger.clone(),
        10,
    );
    assert!(matches!(
        StartStageRun::new(auto, bad_f, 0, (env.node, env.realm)),
        Err(AutomationError::Invalid(_))
    ));
}

#[tokio::test]
async fn merges_submission_inputs() {
    let env = Env::new().await;
    let wf_id = Ulid::from_bytes([63; 16]);
    let spec = run_spec(wf_id);
    let auto = env.create_active(spec.clone()).await;
    let ver = Ulid::from_parts(20, 1);

    let sub_f = Firing::new(
        Ulid::from_bytes([116; 16]),
        auto.automation_id,
        auto.group_id,
        auto.revision,
        &spec,
        TriggerPayload::AppletSubmission {
            applet_id: Ulid::from_bytes([117; 16]),
            version_id: ver,
            pseudonym: "u1".into(),
            guest: false,
            outside_input: false,
            bucket: "raw".into(),
            key: "sub/meta.json".into(),
            files: vec![SubmissionFile {
                name: "reads".into(),
                bucket: "raw".into(),
                key: "sub/r1.fq".into(),
                version_id: ver,
            }],
        },
        10,
    );
    let (sub_pins, sub_json) = parse_inputs(None, &sub_f, env.node).unwrap();
    assert_eq!(sub_pins.len(), 1);
    let parsed_sub: serde_json::Value = serde_json::from_str(&sub_json.unwrap()).unwrap();
    assert_eq!(parsed_sub["reads"]["key"], "sub/r1.fq");

    let mut sub_spec = spec.clone();
    if let StageKind::Run {
        values_json,
        inputs_json,
        ..
    } = &mut sub_spec.stages[0].kind
    {
        *values_json = "{}".into();
        *inputs_json = None;
    }
    let sub_val_f = Firing::new(
        Ulid::from_bytes([122; 16]),
        auto.automation_id,
        auto.group_id,
        auto.revision,
        &sub_spec,
        sub_f.trigger.clone(),
        10,
    );
    let stage_op = StartStageRun::new(auto.clone(), sub_val_f, 0, (env.node, env.realm)).unwrap();
    let merged_vals = stage_op.validation_values().unwrap();
    assert_eq!(
        merged_vals["reads"],
        format!("aruna://raw/sub/r1.fq?version={ver}")
    );

    let remote_node = iroh::SecretKey::from_bytes(&[12; 32]).public();
    let explicit = format!(
        r#"{{"reads": {{"bucket": "raw", "key": "x", "version_id": "{ver}", "source_node_id": "{remote_node}"}}}}"#
    );
    let upload_f = Firing::new(
        Ulid::from_bytes([104; 16]),
        auto.automation_id,
        auto.group_id,
        auto.revision,
        &spec,
        TriggerPayload::DataUploaded {
            bucket: "raw".into(),
            key: "dir/a.csv".into(),
            version_id: ver,
            path: "/p".into(),
            size_bytes: Some(5),
        },
        10,
    );
    let (rem_pins, rem_json) = parse_inputs(Some(&explicit), &upload_f, env.node).unwrap();
    assert_eq!(rem_pins[0].source_node_id, Some(remote_node));
    let parsed_rem: serde_json::Value = serde_json::from_str(&rem_json.unwrap()).unwrap();
    assert_eq!(
        parsed_rem["reads"]["source_node_id"],
        remote_node.to_string()
    );
}

#[tokio::test]
async fn checks_template_errors() {
    let env = Env::new().await;
    let wf_id = Ulid::from_bytes([63; 16]);
    let mut tmpl_spec = run_spec(wf_id);
    if let StageKind::Run {
        values_json,
        inputs_json,
        ..
    } = &mut tmpl_spec.stages[0].kind
    {
        *values_json = "{{trigger.values}}".into();
        *inputs_json = None;
    }
    let sample_obj = json!({"count": 7});
    let (checked_vals, no_files) = render_trigger_stage(
        "{{trigger.values}}",
        None,
        &tmpl_spec.triggers[0],
        &tmpl_spec,
        Some(&sample_obj),
        env.owner.user_id,
        env.node,
    )
    .unwrap();
    assert_eq!(checked_vals, sample_obj);
    assert!(!no_files);

    let shadow_obj = json!({"values": 7});
    let (shadow_vals, _) = render_trigger_stage(
        "{{trigger.values}}",
        None,
        &tmpl_spec.triggers[0],
        &tmpl_spec,
        Some(&shadow_obj),
        env.owner.user_id,
        env.node,
    )
    .unwrap();
    assert_eq!(shadow_vals, shadow_obj);

    let upload_trig = Trigger::DataUploaded {
        bucket: "raw".into(),
        prefix: "in/".into(),
        pattern: None,
    };
    assert!(matches!(
        render_trigger_stage(
            "{{trigger.values}}",
            None,
            &upload_trig,
            &tmpl_spec,
            Some(&shadow_obj),
            env.owner.user_id,
            env.node,
        ),
        Err(AutomationError::Invalid(_))
    ));

    let ver = Ulid::from_parts(20, 1);
    let applet_trig = Trigger::AppletSubmission {
        applet_id: Some(Ulid::from_bytes([117; 16])),
    };
    let sub_sample = json!({
        "files": [{"name": "reads", "bucket": "raw", "key": "sub/r1.fq", "version_id": ver.to_string()}]
    });
    let (sub_checked, sub_missing) = render_trigger_stage(
        "{}",
        None,
        &applet_trig,
        &tmpl_spec,
        Some(&sub_sample),
        env.owner.user_id,
        env.node,
    )
    .unwrap();
    assert!(!sub_missing);
    assert_eq!(
        sub_checked["reads"],
        format!("aruna://raw/sub/r1.fq?version={ver}")
    );
    let (_, empty_sub) = render_trigger_stage(
        "{}",
        None,
        &applet_trig,
        &tmpl_spec,
        None,
        env.owner.user_id,
        env.node,
    )
    .unwrap();
    assert!(empty_sub);

    let mut bad_tmpl_spec = tmpl_spec.clone();
    if let StageKind::Run { values_json, .. } = &mut bad_tmpl_spec.stages[0].kind {
        *values_json = "{broken".into();
    }
    let bad_auto = env.create_active(bad_tmpl_spec).await;
    let bad_report = drive(
        CheckAutoOperation::new(&env.owner, bad_auto.automation_id, env.node, None),
        &env.ctx,
    )
    .await
    .unwrap();
    assert!(!bad_report.ok);
    assert_eq!(bad_report.workflows_checked, 0);
    assert!(
        bad_report
            .diagnostics
            .iter()
            .any(|d| d.contains("invalid template JSON")),
        "{:?}",
        bad_report.diagnostics
    );
}

#[tokio::test]
async fn rejects_outside_inputs() {
    let env = Env::new().await;
    let wf_id = Ulid::from_bytes([63; 16]);
    let spec = run_spec(wf_id);
    let auto = env.create_active(spec.clone()).await;

    let app_id = Ulid::from_bytes([106; 16]);
    let mut group_applet = crate::applets::change::tests::applet();
    group_applet.applet_id = app_id;
    group_applet.group_id = env.group;
    group_applet.host_node = env.node;
    group_applet.access = Access::GroupMembers;
    group_applet.guests = None;
    env.write_row(
        APPLETS_KEYSPACE,
        applet_key(app_id),
        group_applet.to_bytes().unwrap(),
    )
    .await;
    let outside_trigger = TriggerPayload::AppletSubmission {
        applet_id: app_id,
        version_id: Ulid::from_parts(20, 1),
        pseudonym: "g1".into(),
        guest: true,
        outside_input: true,
        bucket: "out".into(),
        key: "in/sub.json".into(),
        files: Vec::new(),
    };
    let of = Firing::new(
        Ulid::from_bytes([107; 16]),
        auto.automation_id,
        auto.group_id,
        auto.revision,
        &spec,
        outside_trigger,
        10,
    );
    let err = drive(
        StartStageRun::new(auto.clone(), of.clone(), 0, (env.node, env.realm)).unwrap(),
        &env.ctx,
    )
    .await;
    assert_eq!(err, Err(AutomationError::Forbidden));

    let mut err_op = StartStageRun::new(auto, of, 0, (env.node, env.realm)).unwrap();
    err_op.first().unwrap();
    let failed_lookup = err_op.next(IoResult::Child(ChildOutcome::new(Err::<
        Option<Applet>,
        AppletError,
    >(
        AppletError::Storage("io".into()),
    ))));
    assert!(matches!(failed_lookup, Err(AutomationError::Storage(_))));
}

#[tokio::test]
async fn respects_concurrent_cap() {
    let env = Env::new().await;
    let wf_id = Ulid::from_bytes([63; 16]);
    let spec = run_spec(wf_id);
    let auto = env.create_active(spec.clone()).await;

    let live_child = Ulid::from_bytes([108; 16]);
    let child_rec = env.sample_run(live_child, wf_id, RunState::Running, None);
    env.write_row(
        WORKFLOW_RUN_KEYSPACE,
        run_key(live_child),
        child_rec.to_bytes().unwrap(),
    )
    .await;
    let mut f1 = manual_firing(Ulid::from_bytes([109; 16]), &auto, &spec, &env, 10);
    f1.stages[0].state = StageState::Running;
    f1.stages[0].receipt.workflow_run_id = Some(live_child);
    let f2 = manual_firing(Ulid::from_bytes([110; 16]), &auto, &spec, &env, 11);
    write_firing(&env, &f1).await;
    write_firing(&env, &f2).await;

    drive(StepFiringsOperation::new((env.node, env.realm)), &env.ctx)
        .await
        .unwrap();
    let (f2_after, _) = drive(
        GetFiringOperation::new(&env.owner, f2.firing_id, env.node),
        &env.ctx,
    )
    .await
    .unwrap();
    assert_eq!(f2_after.stages[0].state, StageState::Ready);
}

#[tokio::test]
async fn retries_child_cancel() {
    let env = Env::new().await;
    let wf_id = Ulid::from_bytes([63; 16]);
    let spec = run_spec(wf_id);
    let auto = env.create_active(spec.clone()).await;

    let remote_child_id = Ulid::from_bytes([111; 16]);
    let mut remote_child = env.sample_run(remote_child_id, wf_id, RunState::Running, None);
    remote_child.node_id = iroh::SecretKey::from_bytes(&[8; 32]).public();
    env.write_row(
        WORKFLOW_RUN_KEYSPACE,
        run_key(remote_child_id),
        remote_child.to_bytes().unwrap(),
    )
    .await;
    let mut f3 = manual_firing(Ulid::from_bytes([112; 16]), &auto, &spec, &env, 12);
    f3.stages[0].state = StageState::Running;
    f3.stages[0].receipt.workflow_run_id = Some(remote_child_id);
    write_firing(&env, &f3).await;

    let cancelling = drive(
        CancelFiringOperation::new(&env.owner, f3.firing_id, (env.node, env.realm)),
        &env.ctx,
    )
    .await
    .unwrap();
    assert!(!cancelling.stages[0].receipt.cancel_sent);
    assert!(cancelling.stages[0].error.is_some());

    remote_child.node_id = env.node;
    env.write_row(
        WORKFLOW_RUN_KEYSPACE,
        run_key(remote_child_id),
        remote_child.to_bytes().unwrap(),
    )
    .await;
    drive(StepFiringsOperation::new((env.node, env.realm)), &env.ctx)
        .await
        .unwrap();
    let (retried, _) = drive(
        GetFiringOperation::new(&env.owner, f3.firing_id, env.node),
        &env.ctx,
    )
    .await
    .unwrap();
    assert!(retried.stages[0].receipt.cancel_sent);
}

#[tokio::test]
async fn recovers_stranded_run() {
    let env = Env::new().await;
    let wf_id = Ulid::from_bytes([63; 16]);
    let spec = run_spec(wf_id);
    let auto = env.create_active(spec.clone()).await;

    let recovered_child_id = Ulid::from_bytes([118; 16]);
    let recovered_child = env.sample_run(recovered_child_id, wf_id, RunState::Running, None);
    env.write_row(
        WORKFLOW_RUN_KEYSPACE,
        run_key(recovered_child_id),
        recovered_child.to_bytes().unwrap(),
    )
    .await;
    let mut stranded_run = manual_firing(Ulid::from_bytes([119; 16]), &auto, &spec, &env, 14);
    stranded_run.state = FiringState::Cancelling;
    stranded_run.stages[0].state = StageState::Cancelling;
    let idem_key = run_idempotency_key(stranded_run.firing_id, "run", stranded_run.attempt);
    let key_rec = RunKeyRecord {
        run_id: recovered_child_id,
        request_digest: [0; 32],
    };
    env.write_row(
        RUN_IDEMPOTENCY_KEYSPACE,
        run_key_row(auto.group_id, auto.account.unwrap(), &idem_key),
        key_rec.to_bytes().unwrap(),
    )
    .await;
    write_firing(&env, &stranded_run).await;

    drive(StepFiringsOperation::new((env.node, env.realm)), &env.ctx)
        .await
        .unwrap();
    let (rec_f, _) = drive(
        GetFiringOperation::new(&env.owner, stranded_run.firing_id, env.node),
        &env.ctx,
    )
    .await
    .unwrap();
    assert_eq!(
        rec_f.stages[0].receipt.workflow_run_id,
        Some(recovered_child_id)
    );
    assert!(rec_f.stages[0].receipt.cancel_sent);
}

#[tokio::test]
async fn reconciles_parent_jobs() {
    let env = Env::new().await;
    let wf_id = Ulid::from_bytes([63; 16]);
    let spec = run_spec(wf_id);
    let auto = env.create_active(spec.clone()).await;
    seed_job_control(&env).await;
    let acct = auto.account.unwrap();

    let no_job_id = Ulid::from_bytes([123; 16]);
    let mut no_job_run = env.sample_run(no_job_id, wf_id, RunState::Queued, None);
    no_job_run.created_by = acct;
    env.write_row(
        WORKFLOW_RUN_KEYSPACE,
        run_key(no_job_id),
        no_job_run.to_bytes().unwrap(),
    )
    .await;
    let mut stranded_q = manual_firing(Ulid::from_bytes([124; 16]), &auto, &spec, &env, 17);
    stranded_q.stages[0].state = StageState::Running;
    let q_idem = run_idempotency_key(stranded_q.firing_id, "run", stranded_q.attempt);
    env.write_row(
        RUN_IDEMPOTENCY_KEYSPACE,
        run_key_row(auto.group_id, acct, &q_idem),
        RunKeyRecord {
            run_id: no_job_id,
            request_digest: [0; 32],
        }
        .to_bytes()
        .unwrap(),
    )
    .await;

    let dedup_run_id = Ulid::from_bytes([125; 16]);
    let mut dedup_run = env.sample_run(dedup_run_id, wf_id, RunState::Queued, None);
    dedup_run.created_by = acct;
    env.write_row(
        WORKFLOW_RUN_KEYSPACE,
        run_key(dedup_run_id),
        dedup_run.to_bytes().unwrap(),
    )
    .await;
    let dedup_spec = SubmitJobSpec {
        payload: JobPayload::WorkflowRun(Box::new(WorkflowRunSpec {
            run_id: dedup_run_id,
            group_id: env.group,
            created_by: acct,
            realm_id: env.realm,
        })),
        created_by: acct,
        owner_node_id: env.node,
        dedup_key: Some(user_dedup_key(
            acct,
            &format!("workflow-run/{dedup_run_id}"),
        )),
        now_ms: 17,
        retention_ms: RETENTION_MS,
        workspace_mode: WorkspaceMode::None,
        workspace_bucket: None,
        active_cap: None,
    };
    let existing_job = drive(
        SubmitLocalOperation::new(dedup_spec, env.realm, Some((env.node, env.realm))),
        &env.ctx,
    )
    .await
    .unwrap();
    let mut stranded_d = manual_firing(Ulid::from_bytes([126; 16]), &auto, &spec, &env, 18);
    stranded_d.stages[0].state = StageState::Running;
    let d_idem = run_idempotency_key(stranded_d.firing_id, "run", stranded_d.attempt);
    env.write_row(
        RUN_IDEMPOTENCY_KEYSPACE,
        run_key_row(auto.group_id, acct, &d_idem),
        RunKeyRecord {
            run_id: dedup_run_id,
            request_digest: [0; 32],
        }
        .to_bytes()
        .unwrap(),
    )
    .await;

    let cancel_q_id = Ulid::from_bytes([127; 16]);
    let mut cancel_q_run = env.sample_run(cancel_q_id, wf_id, RunState::Queued, None);
    cancel_q_run.created_by = acct;
    env.write_row(
        WORKFLOW_RUN_KEYSPACE,
        run_key(cancel_q_id),
        cancel_q_run.to_bytes().unwrap(),
    )
    .await;
    let mut stranded_cq = manual_firing(Ulid::from_bytes([128; 16]), &auto, &spec, &env, 19);
    stranded_cq.state = FiringState::Cancelling;
    stranded_cq.stages[0].state = StageState::Cancelling;
    let cq_idem = run_idempotency_key(stranded_cq.firing_id, "run", stranded_cq.attempt);
    env.write_row(
        RUN_IDEMPOTENCY_KEYSPACE,
        run_key_row(auto.group_id, acct, &cq_idem),
        RunKeyRecord {
            run_id: cancel_q_id,
            request_digest: [0; 32],
        }
        .to_bytes()
        .unwrap(),
    )
    .await;

    write_firing(&env, &stranded_q).await;
    write_firing(&env, &stranded_d).await;
    write_firing(&env, &stranded_cq).await;
    drive(StepFiringsOperation::new((env.node, env.realm)), &env.ctx)
        .await
        .unwrap();

    let rec_a = WorkflowRunRecord::from_bytes(
        &env.read_row(WORKFLOW_RUN_KEYSPACE, &run_key(no_job_id))
            .await
            .unwrap(),
    )
    .unwrap();
    assert!(rec_a.parent_job_id.is_some());
    let rec_b = WorkflowRunRecord::from_bytes(
        &env.read_row(WORKFLOW_RUN_KEYSPACE, &run_key(dedup_run_id))
            .await
            .unwrap(),
    )
    .unwrap();
    assert_eq!(rec_b.parent_job_id, Some(existing_job.job_id));
    let (cq_done, _) = drive(
        GetFiringOperation::new(&env.owner, stranded_cq.firing_id, env.node),
        &env.ctx,
    )
    .await
    .unwrap();
    assert_eq!(cq_done.state, FiringState::Cancelled);
    let rec_c = WorkflowRunRecord::from_bytes(
        &env.read_row(WORKFLOW_RUN_KEYSPACE, &run_key(cancel_q_id))
            .await
            .unwrap(),
    )
    .unwrap();
    assert_eq!(rec_c.state, RunState::Cancelled);
}

#[tokio::test]
async fn cancels_multiple_children() {
    let env = Env::new().await;
    let wf_id = Ulid::from_bytes([63; 16]);
    let base = run_spec(wf_id);
    let two_stage_spec = Spec {
        triggers: vec![Trigger::Manual { form_json: None }],
        conditions: Default::default(),
        stages: vec![
            base.stages[0].clone(),
            Stage {
                name: "run2".into(),
                ..base.stages[0].clone()
            },
        ],
        scope: base.scope.clone(),
    };
    let two_auto = env.create_active(two_stage_spec.clone()).await;
    let (c1, c2) = (Ulid::from_bytes([129; 16]), Ulid::from_bytes([130; 16]));
    for cid in [c1, c2] {
        let rec = env.sample_run(cid, wf_id, RunState::Running, None);
        env.write_row(WORKFLOW_RUN_KEYSPACE, run_key(cid), rec.to_bytes().unwrap())
            .await;
    }
    let mut two_f = manual_firing(
        Ulid::from_bytes([131; 16]),
        &two_auto,
        &two_stage_spec,
        &env,
        20,
    );
    two_f.stages[0].state = StageState::Running;
    two_f.stages[0].receipt.workflow_run_id = Some(c1);
    two_f.stages[1].state = StageState::Running;
    two_f.stages[1].receipt.workflow_run_id = Some(c2);
    write_firing(&env, &two_f).await;

    let multi = drive(
        CancelFiringOperation::new(&env.owner, two_f.firing_id, (env.node, env.realm)),
        &env.ctx,
    )
    .await
    .unwrap();
    assert!(multi.stages[0].receipt.cancel_sent);
    assert!(multi.stages[1].receipt.cancel_sent);
}

#[tokio::test]
async fn recovers_notify_intents() {
    let env = Env::new().await;
    let notify_spec = Spec {
        triggers: vec![Trigger::Manual { form_json: None }],
        conditions: Default::default(),
        stages: vec![Stage {
            name: "ping".into(),
            needs: Some(vec![]),
            when: When::Passed,
            kind: StageKind::Notify {
                audience: Audience::GroupAdmins,
                message: "done".into(),
            },
        }],
        scope: Scope {
            audiences: vec![Audience::GroupAdmins],
            ..Scope::default()
        },
    };
    let notify_auto = env.create_active(notify_spec.clone()).await;

    let mut stranded_notify = manual_firing(
        Ulid::from_bytes([120; 16]),
        &notify_auto,
        &notify_spec,
        &env,
        15,
    );
    stranded_notify.stages[0].state = StageState::Running;
    let n_stage_id = stage_intent_id(stranded_notify.firing_id, "ping");
    let n_intent = call_intent(0, &[b"group_admins", b"done"]);
    let (_, nk, nv) = settled_row_in(
        AUTOMATION_INTENTS_KEYSPACE,
        n_stage_id,
        &n_intent,
        "3".into(),
    )
    .unwrap();
    env.write_row(AUTOMATION_INTENTS_KEYSPACE, nk, nv).await;
    write_firing(&env, &stranded_notify).await;

    let mut stranded_cancel = manual_firing(
        Ulid::from_bytes([121; 16]),
        &notify_auto,
        &notify_spec,
        &env,
        16,
    );
    stranded_cancel.state = FiringState::Cancelling;
    stranded_cancel.stages[0].state = StageState::Cancelling;
    let c_stage_id = stage_intent_id(stranded_cancel.firing_id, "ping");
    let pend_rec = IntentRecord {
        digest: n_intent.digest,
        state: IntentState::Pending,
    };
    env.write_row(
        AUTOMATION_INTENTS_KEYSPACE,
        intent_key(c_stage_id, 0),
        postcard::to_allocvec(&pend_rec).unwrap(),
    )
    .await;
    write_firing(&env, &stranded_cancel).await;

    drive(StepFiringsOperation::new((env.node, env.realm)), &env.ctx)
        .await
        .unwrap();

    let (done_notify, _) = drive(
        GetFiringOperation::new(&env.owner, stranded_notify.firing_id, env.node),
        &env.ctx,
    )
    .await
    .unwrap();
    assert_eq!(done_notify.state, FiringState::Succeeded);
    assert_eq!(done_notify.stages[0].receipt.notified, Some(3));
    assert!(
        env.read_row(
            AUTOMATION_RUNS_KEYSPACE,
            &active_key(stranded_notify.firing_id)
        )
        .await
        .is_none()
    );

    let (fin_cancel, _) = drive(
        GetFiringOperation::new(&env.owner, stranded_cancel.firing_id, env.node),
        &env.ctx,
    )
    .await
    .unwrap();
    assert_eq!(fin_cancel.state, FiringState::Cancelled);
    let unk_after: IntentRecord = postcard::from_bytes(
        &env.read_row(AUTOMATION_INTENTS_KEYSPACE, &intent_key(c_stage_id, 0))
            .await
            .unwrap(),
    )
    .unwrap();
    assert!(matches!(unk_after.state, IntentState::Unknown { .. }));
}

#[tokio::test]
async fn flags_missing_child() {
    let env = Env::new().await;
    let wf_id = Ulid::from_bytes([63; 16]);
    let spec = run_spec(wf_id);
    let auto = env.create_active(spec.clone()).await;

    let mut f4 = manual_firing(Ulid::from_bytes([113; 16]), &auto, &spec, &env, 13);
    f4.stages[0].state = StageState::Running;
    f4.stages[0].receipt.workflow_run_id = Some(Ulid::from_bytes([114; 16]));
    write_firing(&env, &f4).await;

    drive(
        StepFiringsOperation::new((env.node, env.realm))
            .with_disabled_features(BTreeSet::from([Feature::Workflows])),
        &env.ctx,
    )
    .await
    .unwrap();
    let (missing, _) = drive(
        GetFiringOperation::new(&env.owner, f4.firing_id, env.node),
        &env.ctx,
    )
    .await
    .unwrap();
    assert_eq!(missing.state, FiringState::NeedsAttention);
    assert_eq!(missing.stages[0].state, StageState::NeedsAttention);
}

// A child left unknown after its last attempt frees the one slot and asks a person; a stage
// resolved by hand stays resolved, and a late success still settles the other.
#[tokio::test]
async fn unknown_child_attention() {
    let env = Env::new().await;
    let wf_id = Ulid::from_bytes([63; 16]);
    let spec = run_spec(wf_id);
    let auto = env.create_active(spec.clone()).await;
    let reason = "the coordinator ended without a result: channel closed";

    let (late_id, manual_id) = (Ulid::from_bytes([150; 16]), Ulid::from_bytes([151; 16]));
    let mut late_rec = env.sample_run(late_id, wf_id, RunState::Unknown, None);
    late_rec.error = Some(reason.into());
    let mut manual_rec = late_rec.clone();
    manual_rec.run_id = manual_id;
    for rec in [&late_rec, &manual_rec] {
        env.write_row(
            WORKFLOW_RUN_KEYSPACE,
            run_key(rec.run_id),
            rec.to_bytes().unwrap(),
        )
        .await;
    }
    let mut late_f = manual_firing(Ulid::from_bytes([152; 16]), &auto, &spec, &env, 10);
    late_f.stages[0].state = StageState::Running;
    late_f.stages[0].receipt.workflow_run_id = Some(late_id);
    let mut manual_f = manual_firing(Ulid::from_bytes([153; 16]), &auto, &spec, &env, 11);
    manual_f.stages[0].state = StageState::Running;
    manual_f.stages[0].receipt.workflow_run_id = Some(manual_id);
    let waiting = manual_firing(Ulid::from_bytes([154; 16]), &auto, &spec, &env, 12);
    for firing in [&late_f, &manual_f, &waiting] {
        write_firing(&env, firing).await;
    }

    let step = || drive(StepFiringsOperation::new((env.node, env.realm)), &env.ctx);
    let firing = |id| drive(GetFiringOperation::new(&env.owner, id, env.node), &env.ctx);
    step().await.unwrap();
    for id in [late_f.firing_id, manual_f.firing_id] {
        let (flagged, _) = firing(id).await.unwrap();
        assert_eq!(flagged.state, FiringState::NeedsAttention);
        assert_eq!(flagged.stages[0].state, StageState::NeedsAttention);
        assert_eq!(flagged.stages[0].error.as_deref(), Some(reason));
        assert_eq!(flagged.active_runs(), 0);
    }
    step().await.unwrap();
    let (started, _) = firing(waiting.firing_id).await.unwrap();
    assert_ne!(started.stages[0].state, StageState::Ready);

    let resolve = ResolveStageOperation::new(
        &env.owner,
        manual_f.firing_id,
        "run".into(),
        false,
        None,
        env.node,
    );
    let resolved = drive(resolve, &env.ctx).await.unwrap();
    assert_eq!(resolved.state, FiringState::Failed);

    late_rec.state = RunState::Succeeded;
    late_rec.error = None;
    manual_rec.state = RunState::Succeeded;
    for rec in [&late_rec, &manual_rec] {
        env.write_row(
            WORKFLOW_RUN_KEYSPACE,
            run_key(rec.run_id),
            rec.to_bytes().unwrap(),
        )
        .await;
    }
    step().await.unwrap();
    let (settled, _) = firing(late_f.firing_id).await.unwrap();
    assert_eq!(settled.state, FiringState::Succeeded);
    assert_eq!(settled.stages[0].state, StageState::Succeeded);
    assert_eq!(settled.stages[0].error, None);
    let (kept, _) = firing(manual_f.firing_id).await.unwrap();
    assert_eq!(kept.stages[0].state, StageState::Failed);
}

#[tokio::test]
async fn preserves_deleted_id() {
    let env = Env::new().await;
    let wf_id = Ulid::from_bytes([64; 16]);
    let spec = run_spec(wf_id);
    let auto = env.create_active(spec.clone()).await;
    let acct = auto.account.unwrap();

    let gone_id = Ulid::from_bytes([140; 16]);
    let mut gone_run = manual_firing(Ulid::from_bytes([141; 16]), &auto, &spec, &env, 10);
    gone_run.stages[0].state = StageState::Running;
    let gone_idem = run_idempotency_key(gone_run.firing_id, "run", gone_run.attempt);
    env.write_row(
        RUN_IDEMPOTENCY_KEYSPACE,
        run_key_row(auto.group_id, acct, &gone_idem),
        RunKeyRecord {
            run_id: gone_id,
            request_digest: [0; 32],
        }
        .to_bytes()
        .unwrap(),
    )
    .await;

    let gone_cid = Ulid::from_bytes([142; 16]);
    let mut gone_can = manual_firing(Ulid::from_bytes([143; 16]), &auto, &spec, &env, 11);
    gone_can.state = FiringState::Cancelling;
    gone_can.stages[0].state = StageState::Cancelling;
    let gcan_idem = run_idempotency_key(gone_can.firing_id, "run", gone_can.attempt);
    env.write_row(
        RUN_IDEMPOTENCY_KEYSPACE,
        run_key_row(auto.group_id, acct, &gcan_idem),
        RunKeyRecord {
            run_id: gone_cid,
            request_digest: [0; 32],
        }
        .to_bytes()
        .unwrap(),
    )
    .await;

    write_firing(&env, &gone_run).await;
    write_firing(&env, &gone_can).await;
    drive(StepFiringsOperation::new((env.node, env.realm)), &env.ctx)
        .await
        .unwrap();

    let (gone_after, _) = drive(
        GetFiringOperation::new(&env.owner, gone_run.firing_id, env.node),
        &env.ctx,
    )
    .await
    .unwrap();
    assert_eq!(gone_after.state, FiringState::NeedsAttention);
    assert_eq!(gone_after.stages[0].receipt.workflow_run_id, Some(gone_id));

    let (gcan_after, _) = drive(
        GetFiringOperation::new(&env.owner, gone_can.firing_id, env.node),
        &env.ctx,
    )
    .await
    .unwrap();
    assert_eq!(gcan_after.state, FiringState::Cancelled);
    assert_eq!(gcan_after.stages[0].receipt.workflow_run_id, Some(gone_cid));
}

#[tokio::test]
async fn finishes_direct_cancel() {
    let env = Env::new().await;
    let wf_id = Ulid::from_bytes([64; 16]);
    let spec = run_spec(wf_id);
    let auto = env.create_active(spec.clone()).await;
    let acct = auto.account.unwrap();

    let direct_id = Ulid::from_bytes([144; 16]);
    let mut direct_rec = env.sample_run(direct_id, wf_id, RunState::Cancelling, None);
    direct_rec.created_by = acct;
    direct_rec.attempts = 0;
    env.write_row(
        WORKFLOW_RUN_KEYSPACE,
        run_key(direct_id),
        direct_rec.to_bytes().unwrap(),
    )
    .await;
    let mut direct_f = manual_firing(Ulid::from_bytes([145; 16]), &auto, &spec, &env, 12);
    direct_f.stages[0].state = StageState::Running;
    let dir_idem = run_idempotency_key(direct_f.firing_id, "run", direct_f.attempt);
    env.write_row(
        RUN_IDEMPOTENCY_KEYSPACE,
        run_key_row(auto.group_id, acct, &dir_idem),
        RunKeyRecord {
            run_id: direct_id,
            request_digest: [0; 32],
        }
        .to_bytes()
        .unwrap(),
    )
    .await;
    write_firing(&env, &direct_f).await;

    drive(StepFiringsOperation::new((env.node, env.realm)), &env.ctx)
        .await
        .unwrap();

    let (dir_after, _) = drive(
        GetFiringOperation::new(&env.owner, direct_f.firing_id, env.node),
        &env.ctx,
    )
    .await
    .unwrap();
    assert_eq!(dir_after.state, FiringState::Cancelled);
    assert_eq!(dir_after.stages[0].receipt.workflow_run_id, Some(direct_id));
    let dir_rec = WorkflowRunRecord::from_bytes(
        &env.read_row(WORKFLOW_RUN_KEYSPACE, &run_key(direct_id))
            .await
            .unwrap(),
    )
    .unwrap();
    assert_eq!(dir_rec.state, RunState::Cancelled);
}

#[tokio::test]
async fn defers_unavailable_placement() {
    let env = Env::new().await;
    let wf_id = Ulid::from_bytes([64; 16]);
    let spec = run_spec(wf_id);
    let auto = env.create_active(spec.clone()).await;
    let acct = auto.account.unwrap();

    let defer_id = Ulid::from_bytes([146; 16]);
    let mut defer_rec = env.sample_run(defer_id, wf_id, RunState::Queued, None);
    defer_rec.created_by = acct;
    defer_rec.attempts = 0;
    env.write_row(
        WORKFLOW_RUN_KEYSPACE,
        run_key(defer_id),
        defer_rec.to_bytes().unwrap(),
    )
    .await;
    let mut defer_f = manual_firing(Ulid::from_bytes([147; 16]), &auto, &spec, &env, 13);
    defer_f.stages[0].state = StageState::Running;
    let def_idem = run_idempotency_key(defer_f.firing_id, "run", defer_f.attempt);
    env.write_row(
        RUN_IDEMPOTENCY_KEYSPACE,
        run_key_row(auto.group_id, acct, &def_idem),
        RunKeyRecord {
            run_id: defer_id,
            request_digest: [0; 32],
        }
        .to_bytes()
        .unwrap(),
    )
    .await;

    let live_id = Ulid::from_bytes([148; 16]);
    let live_rec = env.sample_run(live_id, wf_id, RunState::Running, None);
    env.write_row(
        WORKFLOW_RUN_KEYSPACE,
        run_key(live_id),
        live_rec.to_bytes().unwrap(),
    )
    .await;
    let mut live_f = manual_firing(Ulid::from_bytes([149; 16]), &auto, &spec, &env, 14);
    live_f.state = FiringState::Cancelling;
    live_f.stages[0].state = StageState::Cancelling;
    live_f.stages[0].receipt.workflow_run_id = Some(live_id);

    write_firing(&env, &defer_f).await;
    write_firing(&env, &live_f).await;
    drive(StepFiringsOperation::new((env.node, env.realm)), &env.ctx)
        .await
        .unwrap();

    let (live_after, _) = drive(
        GetFiringOperation::new(&env.owner, live_f.firing_id, env.node),
        &env.ctx,
    )
    .await
    .unwrap();
    assert!(live_after.stages[0].receipt.cancel_sent);
    let (def_after, _) = drive(
        GetFiringOperation::new(&env.owner, defer_f.firing_id, env.node),
        &env.ctx,
    )
    .await
    .unwrap();
    assert_eq!(def_after.stages[0].state, StageState::Running);
    assert_eq!(def_after.stages[0].receipt.workflow_run_id, None);
}

#[tokio::test]
async fn propagates_dedup_storage() {
    let env = Env::new().await;
    let wf_id = Ulid::from_bytes([64; 16]);
    let spec = run_spec(wf_id);
    let auto = env.create_active(spec).await;
    let acct = auto.account.unwrap();
    let defer_id = Ulid::from_bytes([146; 16]);
    let mut defer_rec = env.sample_run(defer_id, wf_id, RunState::Queued, None);
    defer_rec.created_by = acct;
    defer_rec.attempts = 0;

    let mut dedup_op = DedupJobOperation::new(acct, b"dedup");
    assert!(matches!(dedup_op.first(), Ok(Next::Call(IoCall::Child(_)))));
    let dedup_err = dedup_op
        .next(IoResult::Child(ChildOutcome::new(Err::<
            Option<(JobId, [u8; 32])>,
            _,
        >(
            JobMutationError::Storage("timeout".into()),
        ))))
        .unwrap_err();
    let mut rec_op = ReconcileRunOperation::new(defer_id, (env.node, env.realm), false, None);
    assert!(matches!(rec_op.first(), Ok(Next::Call(IoCall::Read(_)))));
    let step_dedup = rec_op.next(IoResult::Values(vec![Some(
        defer_rec.to_bytes().unwrap().into(),
    )]));
    assert!(matches!(step_dedup, Ok(Next::Call(IoCall::Child(_)))));
    let rec_out = rec_op.next(IoResult::Child(ChildOutcome::new(Err::<
        Option<(JobId, [u8; 32])>,
        SubmitJobError,
    >(dedup_err))));
    assert_eq!(rec_out, Ok(Next::Done(ReconciledRun::Deferred)));
}

#[tokio::test]
async fn isolates_sibling_stages() {
    let env = Env::new().await;
    let wf_id = Ulid::from_bytes([64; 16]);
    let base = run_spec(wf_id);
    let par_spec = Spec {
        triggers: vec![Trigger::Manual { form_json: None }],
        conditions: Default::default(),
        stages: vec![
            Stage {
                name: "run_a".into(),
                ..base.stages[0].clone()
            },
            Stage {
                name: "run_b".into(),
                ..base.stages[0].clone()
            },
            Stage {
                name: "done".into(),
                needs: Some(vec!["run_b".into()]),
                when: When::Passed,
                kind: StageKind::Notify {
                    audience: Audience::GroupAdmins,
                    message: "b finished".into(),
                },
            },
        ],
        scope: Scope {
            workflows: vec![(wf_id, 1)],
            audiences: vec![Audience::GroupAdmins],
            ..Scope::default()
        },
    };
    let par_auto = env.create_active(par_spec.clone()).await;
    let par_acct = par_auto.account.unwrap();
    let par_def_id = Ulid::from_bytes([150; 16]);
    let mut par_def_rec = env.sample_run(par_def_id, wf_id, RunState::Queued, None);
    par_def_rec.created_by = par_acct;
    par_def_rec.attempts = 0;
    env.write_row(
        WORKFLOW_RUN_KEYSPACE,
        run_key(par_def_id),
        par_def_rec.to_bytes().unwrap(),
    )
    .await;
    let par_done_id = Ulid::from_bytes([151; 16]);
    let par_done_rec = env.sample_run(par_done_id, wf_id, RunState::Succeeded, None);
    env.write_row(
        WORKFLOW_RUN_KEYSPACE,
        run_key(par_done_id),
        par_done_rec.to_bytes().unwrap(),
    )
    .await;
    let mut par_f = manual_firing(Ulid::from_bytes([152; 16]), &par_auto, &par_spec, &env, 15);
    par_f.stages[0].state = StageState::Running;
    par_f.stages[1].state = StageState::Running;
    par_f.stages[1].receipt.workflow_run_id = Some(par_done_id);
    let par_idem = run_idempotency_key(par_f.firing_id, "run_a", par_f.attempt);
    env.write_row(
        RUN_IDEMPOTENCY_KEYSPACE,
        run_key_row(par_auto.group_id, par_acct, &par_idem),
        RunKeyRecord {
            run_id: par_def_id,
            request_digest: [0; 32],
        }
        .to_bytes()
        .unwrap(),
    )
    .await;
    write_firing(&env, &par_f).await;

    drive(StepFiringsOperation::new((env.node, env.realm)), &env.ctx)
        .await
        .unwrap();

    let (par_after, _) = drive(
        GetFiringOperation::new(&env.owner, par_f.firing_id, env.node),
        &env.ctx,
    )
    .await
    .unwrap();
    assert_eq!(par_after.state, FiringState::Running);
    assert_eq!(par_after.stages[0].state, StageState::Running);
    assert_eq!(par_after.stages[0].receipt.workflow_run_id, None);
    assert_eq!(par_after.stages[1].state, StageState::Succeeded);
    assert_eq!(par_after.stages[2].state, StageState::Succeeded);
    assert!(par_after.stages[2].receipt.notified.unwrap_or(0) >= 1);
}

async fn change_auto(env: &Env, id: Ulid, change: AutomationChange) -> Automation {
    let op = ChangeAutomationOperation::new(&env.owner, (id, None), change, env.node);
    drive(op, &env.ctx).await.unwrap()
}

async fn step_firings(env: &Env) {
    drive(StepFiringsOperation::new((env.node, env.realm)), &env.ctx)
        .await
        .unwrap();
}

async fn read_firing(env: &Env, id: Ulid) -> Firing {
    let get = GetFiringOperation::new(&env.owner, id, env.node);
    drive(get, &env.ctx).await.unwrap().0
}

/// An active automation that may write its results bucket, with the rights its runs act with.
async fn delivering_auto(env: &Env) -> (Ulid, AuthContext) {
    let mut spec = run_spec(Ulid::from_bytes([63; 16]));
    let results = object_permission_path(env.realm, env.group, env.node, "out", "runs");
    spec.scope.write = vec![format!("{results}/**")];
    let auto = env.create_active(spec.clone()).await;
    let run = automation_auth_for(&auto, &spec, env.realm).unwrap();
    (auto.automation_id, run)
}

/// The check that a started run passes before a task writes, and before its results arrive.
async fn deliver_result(env: &Env, run: &AuthContext) -> Result<(), CatalogError> {
    let target = ("out", "runs/result.txt");
    let check = ObjectAccessOperation::new(run, env.node, target, Permission::WRITE);
    drive(check, &env.ctx).await.map(|_| ())
}

#[tokio::test]
async fn pause_keeps_rights() {
    let env = Env::new().await;
    let (id, run) = delivering_auto(&env).await;
    assert_eq!(deliver_result(&env, &run).await, Ok(()));

    change_auto(&env, id, AutomationChange::Pause(PauseReason::Owner)).await;
    assert_eq!(deliver_result(&env, &run).await, Ok(()), "paused");

    // A new approval that is asked for during the pause does not end the runs either.
    change_auto(&env, id, AutomationChange::RequestApproval).await;
    let upkeep = AutoUpkeepOperation::new((env.node, env.realm), 100);
    drive(upkeep, &env.ctx).await.unwrap();
    assert_eq!(deliver_result(&env, &run).await, Ok(()), "waiting");

    let deleted = change_auto(&env, id, AutomationChange::Delete).await;
    assert_eq!(deleted.role_id, None);
    let refused = deliver_result(&env, &run).await;
    assert_eq!(refused, Err(CatalogError::Forbidden));
}

/// Ends a firing: its last state is stored and nothing lists it as active any more.
async fn end_firing(env: &Env, mut firing: Firing) {
    firing.state = FiringState::Succeeded;
    write_firing(env, &firing).await;
    let row = (AUTOMATION_RUNS_KEYSPACE, active_key(firing.firing_id));
    let effect = StorageEffect::BatchDelete {
        deletes: vec![row],
        txn_id: None,
    };
    env.ctx.storage_handle.send_storage_effect(effect).await;
}

#[tokio::test]
async fn change_keeps_runs() {
    // A changed automation keeps the rights of a run on its earlier version until that run ends,
    // also when it is paused meanwhile. Then an upkeep takes them, and nothing gives them back.
    for paused in [false, true] {
        let env = Env::new().await;
        let (id, run) = delivering_auto(&env).await;
        let get = |env: &Env| AutomationAccessOperation::new(&env.owner, id, env.node, Need::Read);
        let auto = drive(get(&env), &env.ctx).await.unwrap();
        let mut firing = manual_firing(Ulid::from_bytes([160; 16]), &auto, &auto.spec, &env, 10);
        firing.stages[0].state = StageState::Running;
        write_firing(&env, &firing).await;

        let mut spec = auto.spec.clone();
        let StageKind::Run { output_prefix, .. } = &mut spec.stages[0].kind else {
            panic!("a run stage");
        };
        *output_prefix = Some("later".into());
        let later = object_permission_path(env.realm, env.group, env.node, "out", "later");
        spec.scope.write = vec![format!("{later}/**")];
        let update = |spec| AutomationChange::Update {
            name: None,
            description: Some("changed".into()),
            spec,
            workflow_id: None,
        };
        change_auto(&env, id, update(Some(spec.clone()))).await;
        change_auto(&env, id, AutomationChange::Approve).await;
        assert_eq!(deliver_result(&env, &run).await, Ok(()), "the run goes on");
        if paused {
            change_auto(&env, id, AutomationChange::Pause(PauseReason::Owner)).await;
        }
        let upkeep = || AutoUpkeepOperation::new((env.node, env.realm), 100);
        assert_eq!(drive(upkeep(), &env.ctx).await.unwrap().repaired, 0);
        assert_eq!(deliver_result(&env, &run).await, Ok(()), "still open");

        if paused {
            env.empty_role(id).await;
        }
        end_firing(&env, firing.clone()).await;
        assert_eq!(drive(upkeep(), &env.ctx).await.unwrap().repaired, 1);
        let members = &env.group_auth().await.roles[&id].assigned_users;
        assert_eq!(members.is_empty(), paused, "taken out by an administrator");
        let refused = Err(CatalogError::Forbidden);
        assert_eq!(deliver_result(&env, &run).await, refused, "ended");
        let auto = drive(get(&env), &env.ctx).await.unwrap();
        let own = auto.role_paths(env.realm, env.node).into_iter().collect();
        assert_eq!(env.group_auth().await.roles[&id].permissions, own);

        // The ended run is started again, the automation changed and synced: nothing comes back.
        write_firing(&env, &firing).await;
        change_auto(&env, id, update(None)).await;
        drive(upkeep(), &env.ctx).await.unwrap();
        assert_eq!(deliver_result(&env, &run).await, refused, "started again");
    }
}

#[tokio::test]
async fn change_ends_rights() {
    // Without a run that goes on, a change takes the earlier rights away at once, and an upkeep
    // brings back no role that an administrator removed.
    let env = Env::new().await;
    let (id, run) = delivering_auto(&env).await;
    let get = AutomationAccessOperation::new(&env.owner, id, env.node, Need::Read);
    let auto = drive(get, &env.ctx).await.unwrap();
    let firing = manual_firing(Ulid::from_bytes([161; 16]), &auto, &auto.spec, &env, 10);
    end_firing(&env, firing).await;
    let mut spec = auto.spec.clone();
    spec.scope.write = Vec::new();
    spec.stages = env.base_spec().stages;
    spec.scope.audiences = vec![Audience::GroupAdmins];
    let update = AutomationChange::Update {
        name: None,
        description: None,
        spec: Some(spec),
        workflow_id: None,
    };
    change_auto(&env, id, update).await;
    change_auto(&env, id, AutomationChange::Approve).await;
    let refused = Err(CatalogError::Forbidden);
    assert_eq!(deliver_result(&env, &run).await, refused);

    let remove = RemoveGroupOperation::new(RemoveGroupConfig {
        auth_context: env.owner.clone(),
        actor: env.actor(),
        realm_id: env.realm,
        group_id: env.group,
        role_id: id,
    });
    drive(remove, &env.ctx).await.unwrap();
    let upkeep = AutoUpkeepOperation::new((env.node, env.realm), 100);
    assert_eq!(drive(upkeep, &env.ctx).await.unwrap().repaired, 0);
    assert!(!env.group_auth().await.roles.contains_key(&id));
}

#[tokio::test]
async fn others_narrow_rights() {
    // After the approver has left, another administrator can still take rights away from an
    // active automation, and the account loses them at once.
    let env = Env::new().await;
    let path = |prefix| {
        let path = object_permission_path(env.realm, env.group, env.node, "out", prefix);
        format!("{path}/**")
    };
    let mut spec = run_spec(Ulid::from_bytes([63; 16]));
    spec.scope.write = vec![path("runs"), path("more")];
    let id = env.create_active(spec.clone()).await.automation_id;
    let admins = [env.owner.user_id, env.stranger.user_id];
    env.replace_admins(&admins, env.owner.user_id).await;
    spec.scope.write.pop();
    let update = AutomationChange::Update {
        name: None,
        description: None,
        spec: Some(spec),
        workflow_id: None,
    };
    let change = ChangeAutomationOperation::new(&env.stranger, (id, None), update, env.node);
    let narrowed = drive(change, &env.ctx).await.unwrap();
    assert!(!narrowed.needs_identity_sync());
    let held = &env.group_auth().await.roles[&id].permissions;
    let holds = |prefix| held.contains_key(&path(prefix));
    assert_eq!((holds("runs"), holds("more")), (true, false));

    // The authority of another administrator brings back no membership that was taken away.
    env.empty_role(id).await;
    let update = AutomationChange::Update {
        name: None,
        description: Some("later".into()),
        spec: None,
        workflow_id: None,
    };
    let change = ChangeAutomationOperation::new(&env.stranger, (id, None), update, env.node);
    assert!(drive(change, &env.ctx).await.is_err());
    assert!(env.group_auth().await.roles[&id].assigned_users.is_empty());
}

/// The account of the automation `id`, as it is stored.
async fn stored_account(env: &Env, id: Ulid) -> User {
    let key = UserId::new(id, env.realm).to_bytes().to_vec();
    let row = aruna_runner::testing::read_value(&env.ctx.storage_handle, USER_KEYSPACE, key);
    User::from_bytes(&row.await.unwrap()).unwrap()
}

/// Switches the account of the automation `id` off, as an administrator does.
async fn stop_account(env: &Env, id: Ulid) {
    let off = AccountStatusOperation::new(AccountStatusConfig {
        actor: env.actor(),
        auth_context: env.owner.clone(),
        target: UserId::new(id, env.realm),
        active: false,
        now: 1,
    });
    drive(off, &env.ctx).await.unwrap();
}

#[tokio::test]
async fn stopped_account_stays() {
    // Neither the upkeep nor an edit switches on an account that a person switched off. The
    // automation is paused and says why, until an administrator starts it again.
    for (edited, arrives) in [(false, false), (true, false), (false, true)] {
        let env = Env::new().await;
        let (id, run) = delivering_auto(&env).await;
        if arrives {
            // The switch was made on another node, whose change brings the account's row here.
            let mut account = stored_account(&env, id).await;
            let off = (DEACTIVATED_ATTRIBUTE.to_string(), "true".to_string());
            account.attributes.extend([off]);
            let actor = Actor {
                node_id: iroh::SecretKey::from_bytes(&[8; 32]).public(),
                ..env.actor()
            };
            let row = account.to_bytes(&actor).unwrap();
            let key = account.user_id.to_bytes().to_vec();
            env.write_row(USER_KEYSPACE, key, row).await;
        } else {
            stop_account(&env, id).await;
        }
        let upkeep = || AutoUpkeepOperation::new((env.node, env.realm), 100);
        if edited {
            let update = AutomationChange::Update {
                name: None,
                description: Some("edited".into()),
                spec: None,
                workflow_id: None,
            };
            change_auto(&env, id, update).await;
        } else {
            drive(upkeep(), &env.ctx).await.unwrap();
        }
        let get = AutomationAccessOperation::new(&env.owner, id, env.node, Need::Read);
        let auto = drive(get, &env.ctx).await.unwrap();
        assert_eq!(auto.lifecycle, Lifecycle::Paused, "{edited} {arrives}");
        let reason = PauseReason::Error(ACCOUNT_OFF.to_string());
        assert_eq!(auto.pause_reason, Some(reason));
        assert!(stored_account(&env, id).await.off_by_hand());
        assert_eq!(
            drive(upkeep(), &env.ctx).await.unwrap().repaired,
            0,
            "a second pass changes nothing"
        );

        let resume = |auth| {
            let change = AutomationChange::Resume;
            ChangeAutomationOperation::new(auth, (id, None), change, env.node)
        };
        let refused = drive(resume(&env.member), &env.ctx).await;
        assert_eq!(refused, Err(AutomationError::Forbidden));
        assert!(stored_account(&env, id).await.is_deactivated());
        let started = drive(resume(&env.owner), &env.ctx).await.unwrap();
        assert_eq!(started.lifecycle, Lifecycle::Active);
        assert!(!stored_account(&env, id).await.is_deactivated());
        assert_eq!(deliver_result(&env, &run).await, Ok(()));
        assert_eq!(drive(upkeep(), &env.ctx).await.unwrap().repaired, 0);
    }
}

#[tokio::test]
async fn deletion_always_ends() {
    // An automation can be deleted also when its approver has left and another administrator
    // switched its account off, or removed its role by hand; neither account nor role stays.
    for by_hand in [false, true] {
        let env = Env::new().await;
        let (id, _) = delivering_auto(&env).await;
        let asker = if by_hand { &env.owner } else { &env.stranger };
        if by_hand {
            let remove = RemoveGroupOperation::new(RemoveGroupConfig {
                auth_context: env.owner.clone(),
                actor: env.actor(),
                realm_id: env.realm,
                group_id: env.group,
                role_id: id,
            });
            drive(remove, &env.ctx).await.unwrap();
        } else {
            stop_account(&env, id).await;
            let admins = [env.owner.user_id, env.stranger.user_id];
            env.replace_admins(&admins, env.owner.user_id).await;
        }
        let delete = AutomationChange::Delete;
        let delete = ChangeAutomationOperation::new(asker, (id, None), delete, env.node);
        let deleted = drive(delete, &env.ctx).await.unwrap();
        assert_eq!(deleted.role_id, None, "by hand {by_hand}");
        assert!(!env.group_auth().await.roles.contains_key(&id));
        assert!(stored_account(&env, id).await.is_deactivated());
    }
}

#[tokio::test]
async fn pause_restores_nothing() {
    // A role that an administrator took away comes back with a resume, not with a pause.
    let env = Env::new().await;
    let (id, run) = delivering_auto(&env).await;
    let remove = RemoveGroupOperation::new(RemoveGroupConfig {
        auth_context: env.owner.clone(),
        actor: env.actor(),
        realm_id: env.realm,
        group_id: env.group,
        role_id: id,
    });
    drive(remove, &env.ctx).await.unwrap();
    let refused = Err(CatalogError::Forbidden);
    assert_eq!(deliver_result(&env, &run).await, refused);

    let edit = || AutomationChange::Update {
        name: None,
        description: Some("edited".into()),
        spec: None,
        workflow_id: None,
    };
    change_auto(&env, id, AutomationChange::Pause(PauseReason::Owner)).await;
    change_auto(&env, id, edit()).await;
    change_auto(&env, id, AutomationChange::RequestApproval).await;
    change_auto(&env, id, edit()).await;
    let upkeep = AutoUpkeepOperation::new((env.node, env.realm), 100);
    assert_eq!(drive(upkeep, &env.ctx).await.unwrap().repaired, 0);
    assert_eq!(deliver_result(&env, &run).await, refused);

    change_auto(&env, id, AutomationChange::Reject).await;
    change_auto(&env, id, AutomationChange::Resume).await;
    assert_eq!(deliver_result(&env, &run).await, Ok(()));
}

#[tokio::test]
async fn upkeep_keeps_rights() {
    let env = Env::new().await;
    let (id, run) = delivering_auto(&env).await;

    // The matcher pauses a too long chain without a change of the account; the upkeep follows.
    let pause = AutomationChange::Pause(PauseReason::ChainDepth);
    let write = WriteAutoOperation::node(id, pause, env.owner.user_id, env.realm);
    drive(write, &env.ctx).await.unwrap();
    let upkeep = AutoUpkeepOperation::new((env.node, env.realm), 100);
    drive(upkeep, &env.ctx).await.unwrap();
    assert_eq!(deliver_result(&env, &run).await, Ok(()));
}

#[tokio::test]
async fn paused_runs_cancel() {
    let env = Env::new().await;
    let local = (env.node, env.realm);
    let wf_id = Ulid::from_bytes([63; 16]);
    let mut spec = run_spec(wf_id);
    let mut second = spec.stages[0].clone();
    second.name = "run2".into();
    spec.stages.push(second);
    let auto = env.create_active(spec.clone()).await;
    let child = |byte, node_id| {
        let mut run = env.sample_run(Ulid::from_bytes([byte; 16]), wf_id, RunState::Running, None);
        run.created_by = auto.account.unwrap();
        run.node_id = node_id;
        run
    };
    let away = iroh::SecretKey::from_bytes(&[8; 32]).public();
    let (single, near, far) = (child(153, env.node), child(154, env.node), child(155, away));
    for run in [&single, &near, &far] {
        let row = run.to_bytes().unwrap();
        env.write_row(WORKFLOW_RUN_KEYSPACE, run_key(run.run_id), row)
            .await;
    }
    let mut firing = manual_firing(Ulid::from_bytes([156; 16]), &auto, &spec, &env, 10);
    for (stage, run) in firing.stages.iter_mut().zip([&near, &far]) {
        stage.state = StageState::Running;
        stage.receipt.workflow_run_id = Some(run.run_id);
    }
    write_firing(&env, &firing).await;
    let pause = AutomationChange::Pause(PauseReason::Owner);
    change_auto(&env, auto.automation_id, pause).await;

    // A person stops one workflow run, then the whole automation run.
    let stop = CancelRunOperation::new(&env.owner, single.run_id, local);
    let stopped = drive(stop, &env.ctx).await.unwrap();
    assert!(!matches!(stopped.state, RunState::Running));
    let cancel = CancelFiringOperation::new(&env.owner, firing.firing_id, local);
    let cancelling = drive(cancel, &env.ctx).await.unwrap();
    assert!(cancelling.stages[0].receipt.cancel_sent);
    assert!(!cancelling.stages[1].receipt.cancel_sent);

    // The child that could not be stopped at once is stopped by the next tick.
    let row = child(155, env.node).to_bytes().unwrap();
    env.write_row(WORKFLOW_RUN_KEYSPACE, run_key(far.run_id), row)
        .await;
    step_firings(&env).await;
    let retried = read_firing(&env, firing.firing_id).await;
    assert!(
        retried.stages[1].receipt.cancel_sent,
        "{:?}",
        retried.stages[1].error
    );
}

#[tokio::test]
async fn paused_starts_nothing() {
    let env = Env::new().await;
    let auto = env.create_active(env.base_spec()).await;
    let id = auto.automation_id;
    let waiting = manual_firing(Ulid::from_bytes([157; 16]), &auto, &auto.spec, &env, 10);
    write_firing(&env, &waiting).await;
    change_auto(&env, id, AutomationChange::Pause(PauseReason::Owner)).await;

    let start = StartManualOperation::new(&env.owner, id, env.node, "{}".into());
    let by_hand = drive(start, &env.ctx).await;
    assert!(
        matches!(by_hand, Err(AutomationError::Conflict(_))),
        "{by_hand:?}"
    );
    let version = Ulid::from_bytes([158; 16]);
    let place = (env.realm, env.group, env.node);
    let kept = KeptEvent {
        event_id: Ulid::from_bytes([159; 16]),
        automation_id: id,
        event: SourceEvent::data_uploaded(place, ("raw", "a.csv"), version, None, 1),
        reason: "paused".into(),
        kept_at_ms: 1,
        payload: waiting.trigger.clone(),
    };
    let row = kept.to_bytes().unwrap();
    env.write_row(AUTOMATIONS_KEYSPACE, kept_key(id, kept.event_id), row)
        .await;
    let replay = StartEventsOperation::new(&env.owner, id, env.node, vec![kept.event_id]);
    let by_event = drive(replay, &env.ctx).await;
    assert!(
        matches!(by_event, Err(AutomationError::Conflict(_))),
        "{by_event:?}"
    );
    step_firings(&env).await;
    let held = read_firing(&env, waiting.firing_id).await;
    assert_eq!(held.stages[0].state, StageState::Ready);

    // The stage that waited goes on once the automation is resumed.
    change_auto(&env, id, AutomationChange::Resume).await;
    step_firings(&env).await;
    let done = read_firing(&env, waiting.firing_id).await;
    assert_eq!(done.state, FiringState::Succeeded);
}
