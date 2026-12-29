//! Tests the TES gateway for task mapping, group resolution, input limits and rejections.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::create::task_target;
use super::list::TaskFilters;
use super::spec::{map_execution_spec, parse_input_url, resolve_task_group, target_modes};
use super::view::{
    TaskDetails, TesView, build_task_log, family_record, project_tags, project_task, tes_state,
};
use super::*;
use crate::jobs::family_report;
use crate::routes::execution::jobs::ExecutionTarget;
use crate::server::state::ServerState;
use crate::tests::execution::{auth_for, build_state, management_state, node_id, realm};
use aruna_core::compute::output_glob;
use aruna_core::structs::execution::job::identity::{JobId, JobState};
use aruna_core::structs::execution::job::input::{
    ComputeResources, ExecutionSpec, InputMode, InputSelection, InputSource, JobPayload,
    OutputDestination, WORKFLOW_RUN_TAG,
};
use aruna_core::structs::storage::replication::VersionedObjectArn;
use aruna_ops_work::jobs::route::JobRouteError;
use axum::extract::{ConnectInfo, Path, Query, RawQuery, State};
use axum::http::header::AUTHORIZATION;
use axum::http::{HeaderMap, StatusCode};
use axum::response::IntoResponse;
use axum::{Extension, Json};
use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use std::collections::BTreeMap;
use std::time::{Duration, SystemTime};
use ulid::Ulid;

use axum::body::to_bytes;

use aruna_core::effects::StorageEffect;
use aruna_core::keyspaces::{
    AUTH_KEYSPACE, FAMILY_ALIAS_KEYSPACE, FAMILY_TOMBSTONE_KEYSPACE, GROUP_KEYSPACE,
    REALM_CONFIG_KEYSPACE, USER_ACCESS_KEYSPACE,
};
use aruna_core::request_policy::{PolicyKind, RequestPolicy};
use aruna_core::structs::execution::job::family::{
    JobFamilyId, MAX_DECLARED_OUTPUTS, PhysicalExecutionResult, ResultMessage, SubmissionId,
};
use aruna_core::structs::execution::job::local::{
    JobError, JobRecord, JobResultPayload, OutputObject, WorkspaceMode, workspace_credential_id,
};
use aruna_core::structs::execution::job::prune::FamilyTombstone;
use aruna_core::structs::execution::job::record_keys::{alias_key, family_prefix};
use aruna_core::structs::execution::job::record_rows;
use aruna_core::structs::identity::auth::{Actor, AuthContext};
use aruna_core::structs::identity::group::{Group, GroupAuthorizationDocument};
use aruna_core::structs::identity::realm::{
    RealmAuthorizationDocument, RealmConfigDocument, RealmId,
};
use aruna_core::structs::storage::blob::UserAccess;
use aruna_core::testing::job_at;
use aruna_core::user::id::UserId;
use aruna_test_harness::jobs::insert_job;

fn user(byte: u8) -> UserId {
    UserId::new(Ulid::from_bytes([byte; 16]), realm())
}

const TES_SECRET: &str = "tes-secret";

fn credential(group_id: Ulid) -> UserAccess {
    let user_identity = user(2);
    UserAccess {
        access_key: UserAccess::build_access_key("tes").unwrap(),
        user_identity,
        group_id,
        secret: aruna_core::credential_encryption::EncryptedS3Secret::empty(),
        expiry: SystemTime::now() + Duration::from_secs(60),
        path_restrictions: None,
        issued_by: *node_id().as_bytes(),
        revoked_at: None,
        session: None,
    }
}

/// A credential whose secret is encrypted with the node's issuer-local key,
/// as the create-credential path would have produced.
fn issued_access(state: &ServerState, group_id: Ulid) -> UserAccess {
    let mut access = credential(group_id);
    access
        .encrypt_secret(state.credential_encryption_key(), TES_SECRET, [3; 24])
        .unwrap();
    access
}

fn basic_headers(access: &UserAccess, secret: &str) -> HeaderMap {
    let encoded = STANDARD.encode(format!("{}:{secret}", access.access_key));
    let mut headers = HeaderMap::new();
    headers.insert(AUTHORIZATION, format!("Basic {encoded}").parse().unwrap());
    headers
}

async fn write_credential(state: &ServerState, access: &UserAccess) {
    let _ = state
        .get_ctx()
        .storage_handle
        .send_storage_effect(StorageEffect::Write {
            key_space: USER_ACCESS_KEYSPACE,
            key: access.access_key.as_bytes().into(),
            value: access.to_bytes().unwrap().into(),
            txn_id: None,
        })
        .await;
}

async fn write_auth(state: &ServerState, group_id: Ulid, owner: UserId) {
    let actor = Actor {
        node_id: state.get_node_id(),
        user_id: owner,
        realm_id: realm(),
    };
    let realm_auth = RealmAuthorizationDocument::default_realm_doc(realm());
    let group_auth = GroupAuthorizationDocument::default_group_doc(owner, realm(), group_id);
    let group = Group {
        display_name: "tes-group".to_string(),
        group_id,
        realm_id: realm(),
        roles: group_auth.roles.keys().copied().collect(),
        owner,
    };
    // Request-policy loading fails closed without the realm config, the group
    // record, and the group auth document.
    for (key_space, key, value) in [
        (
            REALM_CONFIG_KEYSPACE,
            realm().as_bytes().to_vec(),
            RealmConfigDocument::default_for_realm(realm(), Vec::new())
                .to_bytes(&actor)
                .unwrap(),
        ),
        (
            AUTH_KEYSPACE,
            realm().as_bytes().to_vec(),
            realm_auth.to_bytes(&actor).unwrap(),
        ),
        (
            AUTH_KEYSPACE,
            group_id.to_bytes().to_vec(),
            group_auth.to_bytes(&actor).unwrap(),
        ),
        (
            GROUP_KEYSPACE,
            group_id.to_bytes().to_vec(),
            group.to_bytes(&actor).unwrap(),
        ),
    ] {
        let _ = state
            .get_ctx()
            .storage_handle
            .send_storage_effect(StorageEffect::Write {
                key_space,
                key: key.into(),
                value: value.into(),
                txn_id: None,
            })
            .await;
    }
}

fn sample_task(group: Ulid) -> TesTask {
    TesTask {
        name: Some("align reads".to_string()),
        description: Some("sample task".to_string()),
        executors: vec![TesExecutor {
            image: "alpine:3".to_string(),
            command: vec!["echo".to_string(), "hi".to_string()],
            workdir: Some("/work".to_string()),
            env: BTreeMap::from([("K".to_string(), "V".to_string())]),
            ..Default::default()
        }],
        inputs: vec![TesInput {
            name: Some("reads".to_string()),
            description: Some("input reads".to_string()),
            url: Some("s3://src/data.csv".to_string()),
            path: "/in/data.csv".to_string(),
            kind: TesFileType::File,
            ..Default::default()
        }],
        outputs: vec![TesOutput {
            name: Some("report".to_string()),
            description: Some("output report".to_string()),
            url: Some("s3://dest/out/report.txt".to_string()),
            path: "/out/report.txt".to_string(),
            ..Default::default()
        }],
        resources: Some(TesResources {
            cpu_cores: Some(2),
            ram_gb: Some(4.0),
            disk_gb: Some(8.0),
            preemptible: Some(true),
            ..Default::default()
        }),
        tags: BTreeMap::from([
            (GROUP_TAG_KEY.to_string(), group.to_string()),
            ("project".to_string(), "alpha".to_string()),
        ]),
        ..Default::default()
    }
}

fn execution_record(job_id: JobId, owner: UserId, spec: ExecutionSpec) -> JobRecord {
    JobRecord::new(
        job_id,
        JobPayload::Execution(spec),
        owner,
        node_id(),
        1_000,
        1_000,
        None,
    )
}

#[test]
fn emits_required_logs() {
    // TES 1.1 requires taskLog.logs and taskLog.outputs to be present;
    // executor logs appear only once the task is terminal.
    let group = Ulid::from_bytes([5u8; 16]);
    let (spec, _) = map_execution_spec(&sample_task(group), None, ExecutionTarget::Realm).unwrap();
    let mut record = execution_record(JobId::from_bytes([9u8; 16]), user(2), spec);

    let running = build_task_log(&record, "");
    assert!(running.logs.is_empty());
    let json = serde_json::to_value(&running).unwrap();
    assert_eq!(json["outputs"], serde_json::json!([]));
    assert_eq!(json["logs"], serde_json::json!([]));

    record.state = JobState::Succeeded;
    record.result = Some(JobResultPayload::Execution {
        exit_code: Some(0),
        workspace_bucket: Some("ws".to_string()),
        outputs: Vec::new(),
        stdout: String::new(),
        stderr: String::new(),
        output_digest: None,
    });
    let terminal = build_task_log(&record, "");
    assert_eq!(terminal.logs.len(), 1);
    assert_eq!(terminal.logs[0].exit_code, Some(0));
}

#[tokio::test]
async fn redacts_internal_detail() {
    // Raw server error text must never reach a TES client on 500.
    let response = TesError::internal("secret backend detail").into_response();
    assert_eq!(response.status(), StatusCode::INTERNAL_SERVER_ERROR);
    let body = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .unwrap();
    let payload: serde_json::Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(payload["msg"], "Internal server error");

    let response = TesError::bad_request("visible reason").into_response();
    let body = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .unwrap();
    let payload: serde_json::Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(payload["msg"], "visible reason");
}

#[test]
fn logs_server_cause() {
    let logs = aruna_test_harness::logs::logged(|| {
        let error = ServerError::InternalError("hidden submit failure".into());
        let response = TesError::from_server(error).into_response();
        assert_eq!(response.status(), StatusCode::INTERNAL_SERVER_ERROR);
    });
    assert!(logs.contains("hidden submit failure"), "{logs}");
}

#[test]
fn maps_submit_errors() {
    // A TES client retries 500, so every non-retryable admission refusal
    // must keep the status the native submit surface answers with.
    use aruna_core::compute::quota::{QuotaDenied, QuotaDimension, QuotaScope};
    use aruna_core::job_request::SubmitJobError;
    use aruna_core::structs::execution::job::input::CompositionError;
    use aruna_core::structs::identity::group_delete::GroupWriteError;
    use aruna_core::structured_id::clock_health::ClockHealthError;

    let cases = [
        (
            SubmitJobError::JobPlanConflict {
                existing_job_id: JobId::from_bytes([7u8; 16]),
            },
            StatusCode::CONFLICT,
        ),
        (
            SubmitJobError::QuotaDenied(QuotaDenied {
                scope: QuotaScope::Group,
                dimension: QuotaDimension::CpuCores,
                observed: 30,
                requested: 8,
                limit: 32,
            }),
            StatusCode::CONFLICT,
        ),
        (
            SubmitJobError::ActiveJobLimit { limit: 4 },
            StatusCode::CONFLICT,
        ),
        (
            SubmitJobError::Composition(CompositionError::KeyConflict("reads".to_string())),
            StatusCode::CONFLICT,
        ),
        (
            SubmitJobError::Composition(CompositionError::MissingVersion("reads".to_string())),
            StatusCode::BAD_REQUEST,
        ),
        (
            SubmitJobError::TooManyOutputs { limit: 1024 },
            StatusCode::BAD_REQUEST,
        ),
        (
            SubmitJobError::InvalidWorkspace("no bucket".to_string()),
            StatusCode::BAD_REQUEST,
        ),
        (SubmitJobError::AuthorityDenied, StatusCode::FORBIDDEN),
        (
            SubmitJobError::OutputDenied("s3://dest".to_string()),
            StatusCode::FORBIDDEN,
        ),
        (
            SubmitJobError::ClockHealth(ClockHealthError::TimestampOverflow {
                timestamp_ms: u64::MAX,
            }),
            StatusCode::SERVICE_UNAVAILABLE,
        ),
        (
            SubmitJobError::TableBucket("lake".to_string()),
            StatusCode::CONFLICT,
        ),
        (SubmitJobError::RunsOff, StatusCode::FORBIDDEN),
        (
            SubmitJobError::GroupWrite(GroupWriteError::Frozen),
            StatusCode::CONFLICT,
        ),
        (
            SubmitJobError::GroupWrite(GroupWriteError::Deleted),
            StatusCode::CONFLICT,
        ),
    ];
    for (error, expected) in cases {
        assert_eq!(TesError::from_submit(error).status, expected);
    }
    let frozen = SubmitJobError::GroupWrite(GroupWriteError::Frozen);
    let native = ServerError::from(crate::jobs::JobRequestError::from_submit(frozen));
    assert_eq!(native.status_code(), StatusCode::CONFLICT);

    // An input refusal names the input and the reason, so the caller can fix it.
    let invalid = TesError::from_submit(SubmitJobError::InvalidWorkspace(
        "s3://data/a.txt: input object not found".to_string(),
    ));
    assert_eq!(invalid.message, "s3://data/a.txt: input object not found");

    // The 503 body carries the fixed reason, never a holder identity.
    let unavailable = TesError::from_submit(SubmitJobError::PlacementUnavailable(
        "node 7 idle".to_string(),
    ));
    assert_eq!(unavailable.status, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(unavailable.message, "job_placement_unavailable");
}

#[test]
fn resolves_task_group() {
    // Pre-authorization group resolution must mirror the mapping rules.
    let group = Ulid::from_bytes([5u8; 16]);
    let other = Ulid::from_bytes([6u8; 16]);
    let task = sample_task(group);
    assert_eq!(resolve_task_group(&task, None).unwrap(), group);
    assert_eq!(resolve_task_group(&task, Some(group)).unwrap(), group);
    assert_eq!(
        resolve_task_group(&task, Some(other)).unwrap_err().status,
        StatusCode::FORBIDDEN
    );

    let mut untagged = task.clone();
    untagged.tags.remove(GROUP_TAG_KEY);
    assert_eq!(resolve_task_group(&untagged, Some(other)).unwrap(), other);
    assert_eq!(
        resolve_task_group(&untagged, None).unwrap_err().status,
        StatusCode::BAD_REQUEST
    );
}

#[test]
fn caps_task_io() {
    // Any number of distinct inputs maps; outputs keep their bound.
    let group = Ulid::from_bytes([5u8; 16]);
    let mut task = sample_task(group);
    let template = task.inputs[0].clone();
    task.inputs = (0..600)
        .map(|index| TesInput {
            path: format!("/inputs/{index}.fq"),
            ..template.clone()
        })
        .collect();
    let (spec, _) = map_execution_spec(&task, None, ExecutionTarget::Realm).expect("inputs map");
    assert_eq!(spec.inputs.len(), 600);
    task.inputs.push(TesInput {
        path: "/inputs/0.fq".to_string(),
        ..template
    });
    let error = map_execution_spec(&task, None, ExecutionTarget::Realm).unwrap_err();
    assert_eq!(error.status, StatusCode::BAD_REQUEST);

    let mut task = sample_task(group);
    task.outputs = vec![task.outputs[0].clone(); MAX_DECLARED_OUTPUTS + 1];
    let error = map_execution_spec(&task, None, ExecutionTarget::Realm).unwrap_err();
    assert_eq!(error.status, StatusCode::BAD_REQUEST);
}

#[test]
fn maps_task() {
    let group = Ulid::from_bytes([5u8; 16]);
    let (spec, dedup) =
        map_execution_spec(&sample_task(group), None, ExecutionTarget::Realm).unwrap();
    assert_eq!(spec.group_id, group);
    assert_eq!(spec.name.as_deref(), Some("align reads"));
    assert_eq!(spec.description.as_deref(), Some("sample task"));
    assert_eq!(spec.tags.get("project").map(String::as_str), Some("alpha"));
    assert_eq!(spec.image, "alpine:3");
    // TES command becomes the entrypoint override; image CMD stays empty.
    assert_eq!(spec.entrypoint, Some(vec!["echo".into(), "hi".into()]));
    assert!(spec.command.is_empty());
    assert_eq!(spec.workdir.as_deref(), Some("/work"));
    assert_eq!(spec.env.get("K").map(String::as_str), Some("V"));
    assert_eq!(spec.resources.cpu_cores, Some(2));
    assert_eq!(spec.resources.ram_bytes, Some(4_000_000_000));
    assert_eq!(spec.resources.disk_bytes, Some(8_000_000_000));
    assert!(spec.resources.preemptible);
    assert_eq!(spec.inputs.len(), 1);
    assert_eq!(spec.inputs[0].mode, InputMode::Mount);
    assert_eq!(spec.inputs[0].dest_key, "in/data.csv");
    assert_eq!(
        spec.inputs[0].container_path.as_deref(),
        Some("/in/data.csv")
    );
    assert_eq!(spec.inputs[0].name.as_deref(), Some("reads"));
    assert_eq!(spec.inputs[0].description.as_deref(), Some("input reads"));
    assert_eq!(spec.file_outputs.len(), 1);
    assert_eq!(spec.file_outputs[0].container_path, "/out/report.txt");
    assert_eq!(spec.file_outputs[0].name.as_deref(), Some("report"));
    assert_eq!(
        spec.file_outputs[0].description.as_deref(),
        Some("output report")
    );
    assert_eq!(
        spec.file_outputs[0].destination,
        OutputDestination::S3 {
            bucket: "dest".to_string(),
            key: "out/report.txt".to_string(),
        }
    );
    assert!(spec.output_prefixes.is_empty());
    assert!(dedup.is_none());
}

#[test]
fn filters_tasks() {
    let group = Ulid::from_bytes([5u8; 16]);
    let (spec, _) = map_execution_spec(&sample_task(group), None, ExecutionTarget::Realm).unwrap();
    let mut record = execution_record(JobId::from_bytes([6u8; 16]), user(2), spec);
    record.state = JobState::Running;
    let uri: axum::http::Uri = "/ga4gh/tes/v1/tasks?state=RUNNING&name_prefix=align&tag_key=project&tag_key=aruna-engine.org%2Fgroup&tag_value=alpha"
            .parse()
            .unwrap();
    let Query(query) = Query::<ListTasksQuery>::try_from_uri(&uri).unwrap();
    let filters = TaskFilters::from_query(&query, uri.query()).unwrap();
    assert!(filters.matches(&record));

    let derived = TaskFilters::from_query(
            &ListTasksQuery::default(),
            Some(&format!(
                "tag_key=aruna-engine.org%2Fjob-id&tag_value={}&tag_key=aruna-engine.org%2Flogical-state&tag_value=running&tag_key=aruna-engine.org%2Fexecutor-kind&tag_value=docker&tag_key=aruna-engine.org%2Festimated-transfer-bytes&tag_value=4096",
                record.job_id
            )),
        )
        .unwrap();
    let details = TaskDetails {
        logical_state: Some("running".to_string()),
        executor_kind: Some("docker".to_string()),
        transfer_bytes: Some(4_096),
        node_id: None,
    };
    assert!(derived.has_derived());
    assert!(derived.matches(&record));
    assert!(derived.matches_details(&record, &details));

    // A workflow run's child task is left out unless the query names the run tag.
    let mut child = record.clone();
    if let JobPayload::Execution(spec) = &mut child.payload {
        spec.tags
            .insert(WORKFLOW_RUN_TAG.to_string(), "run-1".to_string());
    }
    let plain = TaskFilters::from_query(&ListTasksQuery::default(), None).unwrap();
    assert!(plain.matches(&record) && !plain.matches(&child));
    let run = Some("tag_key=aruna-engine.org%2Fworkflow-run&tag_value=run-1");
    let run = TaskFilters::from_query(&ListTasksQuery::default(), run).unwrap();
    assert!(run.matches(&child) && !run.matches(&record));

    let wrong_name = ListTasksQuery {
        name_prefix: Some("other".to_string()),
        ..Default::default()
    };
    assert!(
        !TaskFilters::from_query(&wrong_name, None)
            .unwrap()
            .matches(&record)
    );
    assert!(
        !TaskFilters::from_query(
            &ListTasksQuery::default(),
            Some("tag_key=project&tag_value=beta"),
        )
        .unwrap()
        .matches(&record)
    );
    assert!(
        !TaskFilters::from_query(&ListTasksQuery::default(), Some("tag_key=missing"),)
            .unwrap()
            .matches(&record)
    );
    assert!(
        TaskFilters::from_query(
            &ListTasksQuery {
                state: Some("INVALID".to_string()),
                ..Default::default()
            },
            None,
        )
        .is_err()
    );

    let probe = JobRecord::new(
        JobId::from_bytes([7u8; 16]),
        JobPayload::Probe {
            steps: 1,
            step_sleep_ms: 0,
            fail_at: None,
            panic_at: None,
            cleanup_marker: None,
        },
        user(2),
        node_id(),
        1_000,
        1_000,
        None,
    );
    assert!(
        !TaskFilters::from_query(&ListTasksQuery::default(), None)
            .unwrap()
            .matches(&probe)
    );
}

// A versioned ARN names the realm node and the exact version a local run copies.
#[test]
fn maps_arn_input() {
    let mut task = sample_task(Ulid::from_bytes([5u8; 16]));
    let node = iroh::SecretKey::from_bytes(&[8u8; 32]).public();
    let version = Ulid::from_bytes([9u8; 16]);
    let arn = VersionedObjectArn::new(
        RealmId::from_bytes([3u8; 32]),
        node,
        "src",
        "reads/r1.fastq",
        version,
    )
    .unwrap();
    task.inputs[0].url = Some(arn.to_string());
    let (spec, _) = map_execution_spec(&task, None, ExecutionTarget::Local).unwrap();
    assert_eq!(spec.inputs[0].source_node_id, Some(node));
    assert_eq!(
        spec.inputs[0].source,
        InputSource::S3 {
            bucket: "src".to_string(),
            key: "reads/r1.fastq".to_string(),
            version_id: Some(version.to_string()),
        }
    );

    task.inputs[0].url = Some(format!("arn:aruna:{}", "not-an-arn"));
    assert_eq!(
        map_execution_spec(&task, None, ExecutionTarget::Local)
            .unwrap_err()
            .status,
        StatusCode::BAD_REQUEST
    );
}

#[test]
fn rejects_duplicate_inputs() {
    let mut task = sample_task(Ulid::from_bytes([5u8; 16]));
    let mut input = task.inputs[0].clone();
    input.url = Some("s3://src/other.csv".to_string());
    task.inputs.push(input);
    assert_eq!(
        map_execution_spec(&task, None, ExecutionTarget::Realm)
            .unwrap_err()
            .status,
        StatusCode::BAD_REQUEST
    );
}

#[test]
fn rejects_invalid_size() {
    let mut task = sample_task(Ulid::from_bytes([5u8; 16]));
    for size_gb in [-1.0, 0.0, f64::NAN, 1e-10, f64::MAX] {
        task.resources.as_mut().unwrap().ram_gb = Some(size_gb);
        assert_eq!(
            map_execution_spec(&task, None, ExecutionTarget::Realm)
                .unwrap_err()
                .status,
            StatusCode::BAD_REQUEST
        );
        task.resources.as_mut().unwrap().ram_gb = Some(4.0);
        task.resources.as_mut().unwrap().disk_gb = Some(size_gb);
        assert_eq!(
            map_execution_spec(&task, None, ExecutionTarget::Realm)
                .unwrap_err()
                .status,
            StatusCode::BAD_REQUEST
        );
        task.resources.as_mut().unwrap().disk_gb = Some(8.0);
    }
}

#[test]
fn rejects_multi_executor() {
    let mut task = sample_task(Ulid::from_bytes([5u8; 16]));
    task.executors.push(task.executors[0].clone());
    let error = map_execution_spec(&task, None, ExecutionTarget::Realm).unwrap_err();
    assert_eq!(error.status, StatusCode::BAD_REQUEST);
    assert!(error.message.contains("single executor"));
}

#[test]
fn rejects_missing_group() {
    let mut task = sample_task(Ulid::from_bytes([5u8; 16]));
    task.tags.clear();
    let error = map_execution_spec(&task, None, ExecutionTarget::Realm).unwrap_err();
    assert_eq!(error.status, StatusCode::BAD_REQUEST);
    assert!(error.message.contains(GROUP_TAG_KEY));
}

#[test]
fn defaults_group() {
    let group = Ulid::from_bytes([5u8; 16]);
    let mut task = sample_task(group);
    task.tags.remove(GROUP_TAG_KEY);
    let (spec, _) = map_execution_spec(&task, Some(group), ExecutionTarget::Realm).unwrap();
    assert_eq!(spec.group_id, group);
}

#[test]
fn rejects_group_override() {
    let group = Ulid::from_bytes([5u8; 16]);
    let credential_group = Ulid::from_bytes([6u8; 16]);
    let error = map_execution_spec(
        &sample_task(group),
        Some(credential_group),
        ExecutionTarget::Realm,
    )
    .unwrap_err();
    assert_eq!(error.status, StatusCode::FORBIDDEN);
}

#[test]
fn rejects_invalid_paths() {
    let mut task = sample_task(Ulid::from_bytes([5u8; 16]));
    task.executors[0].workdir = Some("work".to_string());
    assert_eq!(
        map_execution_spec(&task, None, ExecutionTarget::Realm)
            .unwrap_err()
            .status,
        StatusCode::BAD_REQUEST
    );
    task.executors[0].workdir = Some("/work".to_string());
    task.inputs[0].path = "/in/../data.csv".to_string();
    assert_eq!(
        map_execution_spec(&task, None, ExecutionTarget::Realm)
            .unwrap_err()
            .status,
        StatusCode::BAD_REQUEST
    );
    task.inputs[0].path = "/in/data.csv".to_string();
    task.outputs[0].path = "/out//report.txt".to_string();
    assert_eq!(
        map_execution_spec(&task, None, ExecutionTarget::Realm)
            .unwrap_err()
            .status,
        StatusCode::BAD_REQUEST
    );
}

#[test]
fn rejects_unsupported_fields() {
    let mut task = sample_task(Ulid::from_bytes([5u8; 16]));
    task.id = Some("server-owned".to_string());
    assert!(map_execution_spec(&task, None, ExecutionTarget::Realm).is_err());
    task.id = None;
    task.inputs[0].kind = TesFileType::Directory;
    let (spec, _) =
        map_execution_spec(&task, None, ExecutionTarget::Realm).expect("directory maps");
    let InputSource::S3 { key, .. } = &spec.inputs[0].source else {
        panic!("the input names an object");
    };
    assert!(key.ends_with('/') && spec.inputs[0].dest_key.ends_with('/'));
    task.inputs[0].kind = TesFileType::File;
    task.executors[0].stdout = Some("/logs/out".to_string());
    assert!(map_execution_spec(&task, None, ExecutionTarget::Realm).is_err());
    task.executors[0].stdout = None;
    task.volumes.push("/data".to_string());
    assert!(map_execution_spec(&task, None, ExecutionTarget::Realm).is_err());
    task.volumes.clear();
    task.resources
        .as_mut()
        .unwrap()
        .zones
        .push("zone-a".to_string());
    assert!(map_execution_spec(&task, None, ExecutionTarget::Realm).is_err());
}

#[test]
fn maps_wildcard_output() {
    let mut task = sample_task(Ulid::from_bytes([5u8; 16]));
    task.outputs[0].path = "/out/*.txt".to_string();
    task.outputs[0].path_prefix = Some("/out".to_string());
    task.outputs[0].url = Some("s3://dest/results".to_string());

    let (spec, _) = map_execution_spec(&task, None, ExecutionTarget::Realm).unwrap();

    assert_eq!(spec.file_outputs[0].container_path, "/out/*.txt");
    assert_eq!(spec.file_outputs[0].path_prefix.as_deref(), Some("/out"));
}

#[test]
fn maps_directory_output() {
    // Nextflow sends `type: 'dir'` outputs as DIRECTORY with the directory url.
    let mut task = sample_task(Ulid::from_bytes([5u8; 16]));
    task.outputs[0].kind = TesFileType::Directory;
    task.outputs[0].path = "/out/results".to_string();
    task.outputs[0].url = Some("s3://dest/work/results".to_string());

    let (spec, _) = map_execution_spec(&task, None, ExecutionTarget::Realm).unwrap();

    assert_eq!(spec.file_outputs[0].container_path, "/out/results/*");
    assert_eq!(
        spec.file_outputs[0].path_prefix.as_deref(),
        Some("/out/results")
    );

    // A pattern keeps its own prefix and already captures the directories it matches.
    task.outputs[0].path = "/out/res_*".to_string();
    task.outputs[0].path_prefix = Some("/out".to_string());
    let (spec, _) = map_execution_spec(&task, None, ExecutionTarget::Realm).unwrap();
    assert_eq!(spec.file_outputs[0].container_path, "/out/res_*");
    assert_eq!(spec.file_outputs[0].path_prefix.as_deref(), Some("/out"));
}

#[test]
fn adds_nextflow_output() {
    // nf-ga4gh never declares `.command.env`, where Nextflow keeps eval and env outputs.
    let env_glob = |task: &TesTask| {
        let (spec, _) = map_execution_spec(task, None, ExecutionTarget::Realm).unwrap();
        spec.file_outputs
            .into_iter()
            .find(|output| output.container_path == "/work/.command.{en[v],trac[e]}")
    };
    let mut task = sample_task(Ulid::from_bytes([5u8; 16]));
    assert!(env_glob(&task).is_none());

    task.outputs[0].path = "/work/.exitcode".to_string();
    task.outputs[0].url = Some("s3://dest/work/ab/cd/.exitcode".to_string());
    let output = env_glob(&task).expect("an exit code output marks a Nextflow task");
    let glob = output_glob(&output.container_path).unwrap();
    assert!(glob.is_match("/work/.command.env"));
    assert!(glob.is_match("/work/.command.trace"));
    assert!(!glob.is_match("/work/.command.sh"));
    assert_eq!(output.path_prefix.as_deref(), Some("/work"));
    assert_eq!(
        output.destination,
        OutputDestination::S3 {
            bucket: "dest".to_string(),
            key: "work/ab/cd".to_string()
        }
    );

    let mut task = sample_task(Ulid::from_bytes([5u8; 16]));
    task.inputs[0].path = "/work/.command.run".to_string();
    task.inputs[0].url = Some("s3://src/work/ef/.command.run".to_string());
    let output = env_glob(&task).expect("the wrapper input marks a Nextflow task");
    let OutputDestination::S3 { key, .. } = output.destination else {
        panic!("a Nextflow output names its object");
    };
    assert_eq!(key, "work/ef");
}

#[test]
fn accepts_input_match() {
    // Nextflow's SEQTK_TRIM globs `*.fastq.gz` beside its staged reads; capture skips the input.
    let mut task = sample_task(Ulid::from_bytes([5u8; 16]));
    task.inputs[0].path = "/in/data.csv".to_string();
    task.outputs[0].path = "/in/*.csv".to_string();
    task.outputs[0].path_prefix = Some("/in".to_string());

    let (spec, _) = map_execution_spec(&task, None, ExecutionTarget::Realm).unwrap();

    assert_eq!(spec.file_outputs[0].container_path, "/in/*.csv");
}

#[test]
fn shares_glob_url() {
    // Nextflow sends every glob with the task work directory as its url.
    let mut task = sample_task(Ulid::from_bytes([5u8; 16]));
    let glob = |path: &str| TesOutput {
        url: Some("s3://dest/work/ab".to_string()),
        path: path.to_string(),
        path_prefix: Some("/out".to_string()),
        ..Default::default()
    };
    task.outputs = vec![glob("/out/*.html"), glob("/out/*.zip")];

    let (spec, _) = map_execution_spec(&task, None, ExecutionTarget::Realm).unwrap();
    assert_eq!(spec.file_outputs.len(), 2);

    // A literal output still needs its own url, whichever comes first.
    task.outputs[1].path = "/out/report.zip".to_string();
    assert!(map_execution_spec(&task, None, ExecutionTarget::Realm).is_err());
    task.outputs.reverse();
    assert!(map_execution_spec(&task, None, ExecutionTarget::Realm).is_err());
}

#[test]
fn rejects_missing_prefix() {
    let mut task = sample_task(Ulid::from_bytes([5u8; 16]));
    task.outputs[0].path = "/out/*.txt".to_string();

    let error = map_execution_spec(&task, None, ExecutionTarget::Realm).unwrap_err();

    assert_eq!(error.status, StatusCode::BAD_REQUEST);
    assert!(error.message.contains("/out/*.txt"), "{}", error.message);
}

#[test]
fn rejects_foreign_prefix() {
    let mut task = sample_task(Ulid::from_bytes([5u8; 16]));
    task.outputs[0].path = "/out/sub/*.txt".to_string();
    for prefix in ["/other", "/out/s", "/out/*", "out"] {
        task.outputs[0].path_prefix = Some(prefix.to_string());
        let error = map_execution_spec(&task, None, ExecutionTarget::Realm).unwrap_err();
        assert_eq!(error.status, StatusCode::BAD_REQUEST, "{prefix}");
    }
    // The pattern itself must still compile.
    task.outputs[0].path = "/out/[a.txt".to_string();
    task.outputs[0].path_prefix = Some("/out".to_string());
    assert_eq!(
        map_execution_spec(&task, None, ExecutionTarget::Realm)
            .unwrap_err()
            .status,
        StatusCode::BAD_REQUEST
    );
}

#[test]
fn ignores_unused_prefix() {
    // TES 1.1 ignores path_prefix unless the path carries wildcards.
    let mut task = sample_task(Ulid::from_bytes([5u8; 16]));
    task.outputs[0].path_prefix = Some("/out".to_string());

    let (spec, _) = map_execution_spec(&task, None, ExecutionTarget::Realm).unwrap();

    assert!(spec.file_outputs[0].path_prefix.is_none());
}

#[test]
fn rejects_wildcard_input() {
    // TES 1.1 defines wildcards for outputs only.
    let mut task = sample_task(Ulid::from_bytes([5u8; 16]));
    task.inputs[0].path = "/in/*.csv".to_string();

    let error = map_execution_spec(&task, None, ExecutionTarget::Realm).unwrap_err();

    assert_eq!(error.status, StatusCode::BAD_REQUEST);
}

#[test]
fn rejects_duplicate_outputs() {
    let mut task = sample_task(Ulid::from_bytes([5u8; 16]));
    let mut output = task.outputs[0].clone();
    output.url = Some("s3://dest/out/other.txt".to_string());
    task.outputs.push(output);
    assert!(map_execution_spec(&task, None, ExecutionTarget::Realm).is_err());

    task.outputs[1].path = "/out/other.txt".to_string();
    task.outputs[1].url = task.outputs[0].url.clone();
    assert!(map_execution_spec(&task, None, ExecutionTarget::Realm).is_err());

    task.outputs.truncate(1);
    task.outputs[0].path = task.inputs[0].path.clone();
    assert!(map_execution_spec(&task, None, ExecutionTarget::Realm).is_err());
}

#[test]
fn allows_shared_workdir() {
    let mut task = sample_task(Ulid::from_bytes([5u8; 16]));
    task.inputs[0].path = "/work/.command.sh".to_string();
    task.outputs[0].path = "/work/out.txt".to_string();
    assert!(map_execution_spec(&task, None, ExecutionTarget::Realm).is_ok());
}

#[test]
fn maps_states() {
    let spec = || ExecutionSpec {
        group_id: Ulid::from_bytes([5u8; 16]),
        name: None,
        description: None,
        tags: BTreeMap::new(),
        image: "img".to_string(),
        entrypoint: None,
        command: vec!["run".to_string()],
        workdir: None,
        env: BTreeMap::new(),
        resources: ComputeResources::default(),
        executor_constraint: None,
        backend: None,
        inputs: Vec::new(),
        file_outputs: Vec::new(),
        workspace_outputs: Vec::new(),
        output_prefixes: Vec::new(),
        collision_policy: Default::default(),
        target_node_id: None,
        table_job: None,
    };
    let mut record = execution_record(JobId::from_bytes([1u8; 16]), user(2), spec());
    let cases = [
        (JobState::Queued, TesState::Queued),
        (JobState::Claimed, TesState::Queued),
        (JobState::Preparing, TesState::Initializing),
        (JobState::Ready, TesState::Initializing),
        (JobState::Running, TesState::Running),
        (JobState::Cancelling, TesState::Canceling),
        (JobState::Indeterminate, TesState::Unknown),
        (JobState::Succeeded, TesState::Complete),
        (JobState::Cancelled, TesState::Canceled),
    ];
    for (job_state, expected) in cases {
        record.state = job_state;
        assert_eq!(tes_state(&record), expected, "{job_state:?}");
    }
    record.state = JobState::Queued;
    record.cancel_requested = true;
    assert_eq!(tes_state(&record), TesState::Canceling);
    record.cancel_requested = false;
    // Failed splits on evidence.
    record.state = JobState::Failed;
    record.result = None;
    assert_eq!(tes_state(&record), TesState::SystemError);
    record.result = Some(JobResultPayload::Execution {
        exit_code: Some(1),
        workspace_bucket: Some("ws".to_string()),
        outputs: Vec::new(),
        stdout: String::new(),
        stderr: String::new(),
        output_digest: None,
    });
    assert_eq!(tes_state(&record), TesState::ExecutorError);
    // A job that broke its limits has no exit code, and its error is permanent.
    record.last_error = Some(JobError::permanent("backend failure: oom-killed"));
    if let Some(JobResultPayload::Execution { exit_code, .. }) = &mut record.result {
        *exit_code = None;
    }
    assert_eq!(tes_state(&record), TesState::ExecutorError);
    record.last_error = Some(JobError::retryable("node lost"));
    assert_eq!(tes_state(&record), TesState::SystemError);
    record.last_error = Some(JobError::permanent("output copy failed"));
    if let Some(JobResultPayload::Execution { exit_code, .. }) = &mut record.result {
        *exit_code = Some(0);
    }
    assert_eq!(tes_state(&record), TesState::SystemError);
}

#[test]
fn view_projections() {
    let (spec, _) = map_execution_spec(
        &sample_task(Ulid::from_bytes([5u8; 16])),
        None,
        ExecutionTarget::Realm,
    )
    .unwrap();
    let mut record = execution_record(JobId::from_bytes([2u8; 16]), user(2), spec);
    let queued = project_task(
        &record,
        &TaskDetails::default(),
        TesView::Full,
        ("http://x", realm()),
    );
    assert!(queued.logs[0].start_time.is_none());
    assert!(queued.logs[0].logs.is_empty());
    record.state = JobState::Succeeded;
    record.finished_at_ms = Some(2_000);
    record.workspace_bucket = Some("ws-x".to_string());
    let JobPayload::Execution(spec) = &mut record.payload else {
        unreachable!();
    };
    spec.inputs.push(InputSelection {
        source: InputSource::S3 {
            bucket: "native".to_string(),
            key: "workspace-only".to_string(),
            version_id: None,
        },
        source_node_id: None,
        dest_key: "native/input".to_string(),
        mode: InputMode::Snapshot,
        container_path: None,
        name: None,
        description: None,
    });
    spec.output_prefixes.push("native/".to_string());
    record.last_error = Some(JobError::permanent("prior failure"));
    record.result = Some(JobResultPayload::Execution {
        exit_code: Some(0),
        workspace_bucket: Some("ws-x".to_string()),
        outputs: vec![OutputObject {
            node_id: record.owner_node_id,
            bucket: "dest".to_string(),
            key: "out/r.txt".to_string(),
            version_id: Ulid::from_bytes([21u8; 16]),
            execution_id: Ulid::from_bytes([22u8; 16]),
            container_path: "/out/report.txt".to_string(),
            size: 12,
            digest: None,
        }],
        stdout: "hello".to_string(),
        stderr: "error".to_string(),
        output_digest: None,
    });

    let minimal = project_task(
        &record,
        &TaskDetails::default(),
        TesView::Minimal,
        ("http://x", realm()),
    );
    assert!(minimal.executors.is_empty());
    assert!(minimal.logs.is_empty());
    assert_eq!(minimal.state, Some(TesState::Complete));

    let basic = project_task(
        &record,
        &TaskDetails::default(),
        TesView::Basic,
        ("http://x", realm()),
    );
    assert_eq!(basic.name.as_deref(), Some("align reads"));
    assert_eq!(basic.description.as_deref(), Some("sample task"));
    assert_eq!(basic.tags.get("project").map(String::as_str), Some("alpha"));
    assert_eq!(basic.executors.len(), 1);
    assert_eq!(basic.executors[0].command, vec!["echo", "hi"]);
    assert_eq!(basic.executors[0].workdir.as_deref(), Some("/work"));
    assert_eq!(basic.logs.len(), 1);
    assert!(basic.logs[0].system_logs.is_empty());
    assert!(basic.logs[0].logs[0].stdout.is_none());
    assert!(basic.logs[0].logs[0].stderr.is_none());
    assert_eq!(basic.inputs.len(), 1);
    assert_eq!(basic.inputs[0].path, "/in/data.csv");
    assert_eq!(basic.inputs[0].name.as_deref(), Some("reads"));
    assert_eq!(basic.outputs.len(), 1);
    assert_eq!(basic.outputs[0].path, "/out/report.txt");
    assert_eq!(
        basic.outputs[0].url.as_deref(),
        Some("s3://dest/out/report.txt")
    );
    assert_eq!(basic.resources.as_ref().unwrap().disk_gb, Some(8.0));
    assert_eq!(basic.resources.as_ref().unwrap().preemptible, Some(true));

    let full = project_task(
        &record,
        &TaskDetails::default(),
        TesView::Full,
        ("http://x", realm()),
    );
    assert_eq!(full.logs.len(), 1);
    assert_eq!(full.logs[0].logs[0].exit_code, Some(0));
    assert_eq!(full.logs[0].logs[0].stdout.as_deref(), Some("hello"));
    assert_eq!(full.logs[0].logs[0].stderr.as_deref(), Some("error"));
    assert_eq!(full.logs[0].system_logs, vec!["prior failure"]);
    assert_eq!(full.logs[0].outputs.len(), 1);
    assert_eq!(
        full.logs[0].outputs[0].url,
        format!(
            "s3://dest/out/r.txt?versionId={}",
            Ulid::from_bytes([21u8; 16])
        )
    );
    assert_eq!(full.logs[0].outputs[0].path, "/out/report.txt");
}

/// The replicated family behind one succeeded distributed task.
fn family_fixture() -> aruna_ops_work::jobs::lifecycle::report::FamilyReport {
    use aruna_core::jobs::{JobKind, JobStatusView};
    use aruna_core::structs::execution::job::family::{
        EffectiveResources, JobAdmissionRecord, JobRetryPolicy, LogicalJobSpec, LogicalJobState,
        SubmissionId,
    };
    use aruna_core::structs::execution::job::local::{JobProgress, WorkspaceMode};
    use aruna_core::structs::identity::realm::RealmId;
    use aruna_core::structs::placement::record::PlacementRef;
    use aruna_ops_work::jobs::lifecycle::report::FamilyReport;

    let realm_id = RealmId([1u8; 32]);
    let created_by = UserId::new(Ulid::from_bytes([2u8; 16]), realm_id);
    let job_id = JobId::from_bytes([3u8; 16]);
    let node_id = iroh::SecretKey::from_bytes(&[4u8; 32]).public();
    let submission_id = SubmissionId([5u8; 32]);
    let resources = EffectiveResources {
        cpu_cores: 1,
        ram_bytes: 1,
        disk_bytes: 0,
        max_walltime_ms: 1_000,
        preemptible: false,
        gpus: 0,
    };
    let mut payload = ExecutionSpec {
        group_id: Ulid::from_bytes([6u8; 16]),
        name: None,
        description: None,
        tags: BTreeMap::new(),
        image: "img".to_string(),
        entrypoint: None,
        command: vec!["true".to_string()],
        workdir: None,
        env: BTreeMap::new(),
        resources: ComputeResources::default(),
        executor_constraint: None,
        backend: None,
        inputs: Vec::new(),
        file_outputs: Vec::new(),
        workspace_outputs: Vec::new(),
        output_prefixes: Vec::new(),
        collision_policy: Default::default(),
        target_node_id: None,
        table_job: None,
    };
    payload.name = Some("family task".to_string());
    let spec = LogicalJobSpec {
        submission_id,
        job_id,
        origin_node_id: node_id,
        ingress_node_id: node_id,
        realm_id,
        group_id: payload.group_id,
        created_by,
        created_at_ms: 10,
        retention_ms: aruna_core::structs::execution::job::identity::RETENTION_MS,
        payload,
        request_digest: [7u8; 32],
        spec_digest: [8u8; 32],
        resources,
        retry: JobRetryPolicy {
            launches_per_witness: 3,
        },
        admission: JobAdmissionRecord {
            submission_id,
            request_digest: [7u8; 32],
            job_id,
            group_id: Ulid::from_bytes([6u8; 16]),
            admitting_node_id: node_id,
            membership_generation: 0,
            resources,
            admitted_at_ms: 10,
        },
        captured_inputs: Vec::new(),
        input_pages: None,
        output_policies: Vec::new(),
        placement: PlacementRef::NIL,
        session: None,
    };
    let version_id = Ulid::from_bytes([9u8; 16]);
    let execution_id = Ulid::from_bytes([10u8; 16]);
    FamilyReport {
        job: JobStatusView {
            job_id,
            created_by,
            kind: JobKind::Execution,
            state: JobState::Succeeded,
            attempts: 2,
            cancel_requested: false,
            expiry_reason: None,
            created_at_ms: 10,
            updated_at_ms: 20,
            finished_at_ms: Some(20),
            progress: JobProgress::new("phases"),
            last_error: None,
            result: None,
            workspace_bucket: Some("ws".to_string()),
            workspace_mode: WorkspaceMode::None,
            locally_exhausted: false,
            session_runtime: None,
            awaiting_keys: Vec::new(),
            group_id: None,
            started_at_ms: None,
            node_id: None,
        },
        spec,
        submission_id,
        request_digest: [7u8; 32],
        canonical_job_id: job_id,
        aliases: vec![job_id],
        conflicts: 0,
        state: LogicalJobState::Succeeded,
        canonical_execution_id: Some(execution_id),
        canonical_result: Some(PhysicalExecutionResult {
            exit_code: Some(0),
            output_digest: Some([12u8; 32]),
            message: None,
            stdout: ResultMessage::tail("out tail"),
            stderr: ResultMessage::tail("err tail"),
        }),
        executions: 2,
        execution_list: Vec::new(),
        started_at_ms: Some(15),
        duplicate_successes: 1,
        outputs: vec![OutputObject {
            node_id,
            bucket: "dest".to_string(),
            key: "out/r.txt".to_string(),
            version_id,
            execution_id,
            container_path: "/out/report.txt".to_string(),
            size: 12,
            digest: None,
        }],
        output_endpoints: std::collections::BTreeMap::new(),
        revision: 3,
        digest: [11u8; 32],
        cancel_requested: false,
        responder: Some(node_id),
        partial: false,
        locally_exhausted: false,
        plan: None,
    }
}

#[test]
fn family_pins_inputs() {
    // A realm task reports a local input as the exact version captured at accept.
    let mut report = family_fixture();
    let (holder, version) = (node_id(), Ulid::from_bytes([31u8; 16]));
    report.spec.payload.inputs = vec![InputSelection {
        source: InputSource::S3 {
            bucket: "work".to_string(),
            key: "dir/a.txt".to_string(),
            version_id: None,
        },
        source_node_id: None,
        dest_key: "dir/a.txt".to_string(),
        mode: InputMode::Mount,
        container_path: Some("/in/a.txt".to_string()),
        name: None,
        description: None,
    }];
    report.spec.captured_inputs = vec![aruna_core::structs::execution::job::input::CapturedInput {
        destination_key: "dir/a.txt".to_string(),
        source_node_id: holder,
        version_id: version,
        content: aruna_core::structs::execution::job::input::InputContent::Blake3([1; 32]),
        bytes: 1,
        policies: Vec::new(),
        source_group_id: Ulid::from_bytes([5u8; 16]),
        public: false,
        link: None,
        source_pin: None,
        database: None,
        releases: Vec::new(),
        releases_complete: false,
        grant: None,
        served_by: None,
    }];
    let task = project_task(
        &family_record(&report),
        &TaskDetails::from_report(&report),
        TesView::Basic,
        ("http://x", realm()),
    );
    let arn = VersionedObjectArn::new(realm(), holder, "work", "dir/a.txt", version).unwrap();
    assert_eq!(
        task.inputs[0].url.as_deref(),
        Some(arn.to_string().as_str())
    );
}

#[test]
fn family_preserves_versions() {
    use aruna_core::structs::execution::job::family::LogicalJobState;
    // TES preserves canonical output versions and reports none before canonical success.

    let report = family_fixture();
    let version_id = Ulid::from_bytes([9u8; 16]);

    let task = project_task(
        &family_record(&report),
        &TaskDetails::from_report(&report),
        TesView::Full,
        ("http://x", realm()),
    );

    assert_eq!(task.state, Some(TesState::Complete));
    assert_eq!(
        task.logs[0].outputs[0].url,
        format!("s3://dest/out/r.txt?versionId={version_id}")
    );
    // The tails ride the replicated result, so any node answers with them.
    assert_eq!(task.logs[0].logs[0].stdout.as_deref(), Some("out tail"));
    assert_eq!(task.logs[0].logs[0].stderr.as_deref(), Some("err tail"));

    let mut running = report.clone();
    running.job.state = JobState::Running;
    running.state = LogicalJobState::Running;
    let pending = project_task(
        &family_record(&running),
        &TaskDetails::from_report(&running),
        TesView::Full,
        ("http://x", realm()),
    );
    assert_eq!(pending.state, Some(TesState::Running));
    assert!(pending.logs[0].outputs.is_empty());
}

#[test]
fn derives_family_tags() {
    // Placement details are stamped at read time, so a task that was never
    // placed carries the job id and logical state and nothing more.
    use aruna_core::compute::ExecutionTargetId;
    use aruna_ops_work::jobs::lifecycle::report::PlanEstimate;

    let mut report = family_fixture();
    let unplaced = project_task(
        &family_record(&report),
        &TaskDetails::from_report(&report),
        TesView::Basic,
        ("http://x", realm()),
    );
    assert_eq!(
        unplaced.tags.get(ID_TAG_KEY).map(String::as_str),
        Some(report.job.job_id.to_string().as_str())
    );
    assert_eq!(
        unplaced.tags.get(STATE_TAG_KEY).map(String::as_str),
        Some("succeeded")
    );
    assert!(!unplaced.tags.contains_key(KIND_TAG_KEY));
    assert!(!unplaced.tags.contains_key(TRANSFER_TAG_KEY));

    report.plan = Some(PlanEstimate {
        target: Some(ExecutionTargetId {
            node_id: iroh::SecretKey::from_bytes(&[4u8; 32]).public(),
            backend: "docker".to_string(),
            executor_kind: "docker".to_string(),
        }),
        scheduler_node_id: None,
        estimated_transfer_bytes: 4_096,
        estimated_transfer_ms: 12,
        alternatives: 2,
        rejected: 1,
        omitted: 0,
        stored_at_ms: 15,
        inputs: Vec::new(),
        candidates: Vec::new(),
    });
    let details = TaskDetails::from_report(&report);
    let record = family_record(&report);
    for view in [TesView::Basic, TesView::Full] {
        let task = project_task(&record, &details, view, ("http://x", realm()));
        assert_eq!(
            task.tags.get(KIND_TAG_KEY).map(String::as_str),
            Some("docker")
        );
        assert_eq!(
            task.tags.get(TRANSFER_TAG_KEY).map(String::as_str),
            Some("4096")
        );
    }
    let minimal = project_task(&record, &details, TesView::Minimal, ("http://x", realm()));
    assert!(minimal.tags.is_empty());
}

#[test]
fn failure_shows_outputs() {
    // A failed task that kept some of its files names them beside its error.
    let mut report = family_fixture();
    report.job.state = JobState::Failed;
    let details = TaskDetails::from_report(&report);
    let record = family_record(&report);
    let task = project_task(&record, &details, TesView::Full, ("http://x", realm()));
    assert_eq!(task.logs[0].outputs.len(), report.outputs.len());
    assert!(!report.outputs.is_empty());
}

#[test]
fn filters_projected_state() {
    // A failed family's exit code lives only in its projection, so the state
    // filter must agree with the task detail, also next to a derived tag.
    let mut report = family_fixture();
    report.job.state = JobState::Failed;
    report.outputs.clear();
    let mut no_exit = report.clone();
    report.canonical_result.as_mut().unwrap().exit_code = Some(7);
    no_exit.canonical_result = None;
    let job_tag = format!(
        "tag_key=aruna-engine.org%2Fjob-id&tag_value={}",
        report.job.job_id
    );
    for (report, state, expected, other) in [
        (
            &report,
            TesState::ExecutorError,
            "EXECUTOR_ERROR",
            "SYSTEM_ERROR",
        ),
        (
            &no_exit,
            TesState::SystemError,
            "SYSTEM_ERROR",
            "EXECUTOR_ERROR",
        ),
    ] {
        let record = family_record(report);
        let details = TaskDetails::from_report(report);
        let task = project_task(&record, &details, TesView::Minimal, ("http://x", realm()));
        assert_eq!(task.state, Some(state));
        // The admitting node's row has no result, so it must not prefilter.
        let mut local = record.clone();
        local.result = None;
        for raw_query in [None, Some(job_tag.as_str())] {
            let query = |state: &str| ListTasksQuery {
                state: Some(state.to_string()),
                ..Default::default()
            };
            let matching = TaskFilters::from_query(&query(expected), raw_query).unwrap();
            let excluded = TaskFilters::from_query(&query(other), raw_query).unwrap();
            assert!(matching.matches_base(&local) && excluded.matches_base(&local));
            assert!(matching.matches_details(&record, &details));
            assert!(!excluded.matches_details(&record, &details));
        }
    }
}

/// Writes a live user cutoff for `user` into this realm's config.
async fn deactivate(state: &ServerState, user: UserId) {
    use aruna_core::structs::identity::realm::TokenRevocation;
    let now = aruna_clock::unix_timestamp_secs();
    let mut config = RealmConfigDocument::default_for_realm(realm(), Vec::new());
    config.revoked_tokens.push(TokenRevocation {
        token_hash: aruna_core::auth::user_cutoff_hash(&user),
        expires_at: aruna_core::auth::user_cutoff_expiry(now),
    });
    let actor = Actor {
        node_id: node_id(),
        user_id: UserId::nil(realm()),
        realm_id: realm(),
    };
    let write = StorageEffect::Write {
        key_space: REALM_CONFIG_KEYSPACE,
        key: realm().as_bytes().to_vec().into(),
        value: config.to_bytes(&actor).unwrap().into(),
        txn_id: None,
    };
    state
        .get_ctx()
        .storage_handle
        .send_storage_effect(write)
        .await;
}

async fn enroll_device(state: &ServerState, owner: UserId) {
    use aruna_core::structs::identity::auth::Actor;
    use aruna_core::structs::identity::realm::{RealmConfigDocument, RealmNodeKind};
    let mut config = RealmConfigDocument::default_for_realm(realm(), Vec::new());
    config.seed_default_placement();
    config.ensure_node(node_id(), RealmNodeKind::User { owner });
    let actor = Actor {
        node_id: node_id(),
        user_id: UserId::nil(realm()),
        realm_id: realm(),
    };
    let bytes = config.to_bytes(&actor).expect("config serializes");
    let _ = state
        .get_ctx()
        .storage_handle
        .send_storage_effect(StorageEffect::Write {
            key_space: aruna_core::keyspaces::REALM_CONFIG_KEYSPACE,
            key: realm().as_bytes().to_vec().into(),
            value: bytes.into(),
            txn_id: None,
        })
        .await;
}

fn local_task(group: Ulid) -> TesTask {
    let mut task = sample_task(group);
    task.tags
        .insert(TARGET_TAG_KEY.to_string(), "local".to_string());
    task
}

#[tokio::test]
async fn local_needs_device() {
    // A node that serves no device plane refuses the target, not the caller.
    let (_dir, state) = management_state().await;
    let group = Ulid::from_bytes([5u8; 16]);

    let response = create_task(
        State(state),
        Extension(auth_for(user(2))),
        Extension(None),
        HeaderMap::new(),
        Json(local_task(group)),
    )
    .await;

    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
}

#[tokio::test]
async fn local_refuses_stranger() {
    let (_dir, state) = build_state().await;
    enroll_device(&state, user(2)).await;
    let group = Ulid::from_bytes([5u8; 16]);

    let response = create_task(
        State(state),
        Extension(auth_for(user(3))),
        Extension(None),
        HeaderMap::new(),
        Json(local_task(group)),
    )
    .await;

    assert_eq!(response.status(), StatusCode::FORBIDDEN);
}

#[test]
fn maps_target_tag() {
    // The tag is the only way a TES caller asks for the local machine.
    let mut tags = BTreeMap::new();
    assert_eq!(task_target(&tags).unwrap(), ExecutionTarget::Realm);

    tags.insert(TARGET_TAG_KEY.to_string(), "realm".to_string());
    assert_eq!(task_target(&tags).unwrap(), ExecutionTarget::Realm);

    tags.insert(TARGET_TAG_KEY.to_string(), "local".to_string());
    assert_eq!(task_target(&tags).unwrap(), ExecutionTarget::Local);

    tags.insert(TARGET_TAG_KEY.to_string(), "elsewhere".to_string());
    let error = task_target(&tags).unwrap_err();
    assert_eq!(error.status, StatusCode::BAD_REQUEST);
}

#[test]
fn keeps_target_tag() {
    // A local task reports the target it was created with.
    let group = Ulid::from_bytes([5u8; 16]);
    let mut task = sample_task(group);
    task.tags
        .insert(TARGET_TAG_KEY.to_string(), "local".to_string());

    let (spec, _) = map_execution_spec(&task, None, ExecutionTarget::Local).unwrap();

    assert_eq!(
        project_tags(&spec).get(TARGET_TAG_KEY).map(String::as_str),
        Some("local")
    );
}

#[test]
fn rejects_derived_tag() {
    let group = Ulid::from_bytes([5u8; 16]);
    let mut task = sample_task(group);
    task.tags
        .insert(KIND_TAG_KEY.to_string(), "docker".to_string());

    let error = map_execution_spec(&task, None, ExecutionTarget::Realm).unwrap_err();
    assert_eq!(error.status, StatusCode::BAD_REQUEST);
    assert_eq!(error.code.as_deref(), Some("reserved_tag"));
}

#[test]
fn rejects_plugin_tag() {
    let mut task = sample_task(Ulid::from_bytes([5u8; 16]));
    task.tags.insert(
        "aruna-engine.org/plugin-work".to_string(),
        Ulid::nil().to_string(),
    );

    let error = map_execution_spec(&task, None, ExecutionTarget::Realm).unwrap_err();
    assert_eq!(error.status, StatusCode::BAD_REQUEST);
    assert_eq!(error.code.as_deref(), Some("reserved_tag"));
}

#[test]
fn tags_never_commit() {
    // Only the table job routes set the field that makes the node commit a job into a table;
    // a task tag of any name stays a visible tag.
    let mut task = sample_task(Ulid::from_bytes([5u8; 16]));
    task.tags.insert(
        "aruna-engine.org/table-commit".to_string(),
        "{}".to_string(),
    );

    let (spec, _) = map_execution_spec(&task, None, ExecutionTarget::Realm).unwrap();
    assert!(spec.table_job.is_none());
}

#[test]
fn rejects_workflow_tag() {
    let mut task = sample_task(Ulid::from_bytes([5u8; 16]));
    task.tags.insert(
        "aruna-engine.org/workflow-run".to_string(),
        Ulid::nil().to_string(),
    );

    let error = map_execution_spec(&task, None, ExecutionTarget::Realm).unwrap_err();
    assert_eq!(error.status, StatusCode::BAD_REQUEST);
    assert_eq!(error.code.as_deref(), Some("reserved_tag"));
}

#[test]
fn projects_full_command() {
    // Docker runs entrypoint + command together; the projection shows both.
    let mut spec = ExecutionSpec {
        group_id: Ulid::from_bytes([5u8; 16]),
        name: None,
        description: None,
        tags: BTreeMap::new(),
        image: "img".to_string(),
        entrypoint: Some(vec!["/bin/tool".to_string()]),
        command: vec!["--flag".to_string(), "x".to_string()],
        workdir: None,
        env: BTreeMap::new(),
        resources: ComputeResources::default(),
        executor_constraint: None,
        backend: None,
        inputs: Vec::new(),
        file_outputs: Vec::new(),
        workspace_outputs: Vec::new(),
        output_prefixes: Vec::new(),
        collision_policy: Default::default(),
        target_node_id: None,
        table_job: None,
    };
    let record = execution_record(JobId::from_bytes([3u8; 16]), user(2), spec.clone());
    let task = project_task(
        &record,
        &TaskDetails::default(),
        TesView::Basic,
        ("http://x", realm()),
    );
    assert_eq!(task.executors[0].command, vec!["/bin/tool", "--flag", "x"]);

    spec.entrypoint = None;
    let record = execution_record(JobId::from_bytes([4u8; 16]), user(2), spec);
    let task = project_task(
        &record,
        &TaskDetails::default(),
        TesView::Basic,
        ("http://x", realm()),
    );
    assert_eq!(task.executors[0].command, vec!["--flag", "x"]);
}

#[tokio::test]
async fn rejects_basic() {
    let (_dir, state) = build_state().await;
    let group = Ulid::from_bytes([5u8; 16]);
    let access = issued_access(&state, group);
    let mut revoked = access.clone();
    revoked.revoked_at = Some(SystemTime::now());
    let mut expired = access.clone();
    expired.expiry = SystemTime::UNIX_EPOCH;
    let mut foreign_issuer = access.clone();
    foreign_issuer.issued_by = [0u8; 32];

    for (access, secret) in [
        (access, "wrong-secret"),
        (revoked, "tes-secret"),
        (expired, "tes-secret"),
        (foreign_issuer, "tes-secret"),
    ] {
        write_credential(&state, &access).await;
        let error = authenticate_tes(&state, None, &basic_headers(&access, secret), false)
            .await
            .unwrap_err();
        assert_eq!(error.status, StatusCode::UNAUTHORIZED);
    }
}

#[tokio::test]
async fn basic_foreign_owner() {
    // A credential this node issued to a user of another realm signs in here; a nil owner never.
    let (_dir, state) = build_state().await;
    let foreign = RealmId([9u8; 32]);
    let owners = [
        (UserId::new(Ulid::from_bytes([6u8; 16]), foreign), true),
        (UserId::nil(foreign), false),
    ];
    for (owner, accepted) in owners {
        let mut access = credential(Ulid::from_bytes([5u8; 16]));
        access.user_identity = owner;
        access
            .encrypt_secret(state.credential_encryption_key(), TES_SECRET, [3; 24])
            .unwrap();
        write_credential(&state, &access).await;
        let result =
            authenticate_tes(&state, None, &basic_headers(&access, TES_SECRET), false).await;
        match accepted {
            true => {
                let caller = result.unwrap();
                assert_eq!(caller.auth.user_id, owner);
                assert_eq!(caller.auth.realm_id, state.get_realm_id());
                // Deactivating the owner in this realm revokes the older credential.
                deactivate(&state, owner).await;
                let error =
                    authenticate_tes(&state, None, &basic_headers(&access, TES_SECRET), false)
                        .await
                        .unwrap_err();
                assert_eq!(error.status, StatusCode::UNAUTHORIZED);
            }
            false => assert_eq!(result.unwrap_err().status, StatusCode::UNAUTHORIZED),
        }
    }
}

#[tokio::test]
async fn run_key_cutoff() {
    // The key of a run started after its owner's cutoff signs in, that of an earlier run does not.
    let (_dir, state) = build_state().await;
    deactivate(&state, user(2)).await;
    let now_ms = aruna_clock::unix_timestamp_secs() * 1000;
    for (started_ms, accepted) in [(now_ms, true), (now_ms - 3_600_000, false)] {
        let mut access = credential(Ulid::from_bytes([5u8; 16]));
        access.access_key = workspace_credential_id(job_at(started_ms, 7));
        access
            .encrypt_secret(state.credential_encryption_key(), TES_SECRET, [3; 24])
            .unwrap();
        write_credential(&state, &access).await;
        let headers = basic_headers(&access, TES_SECRET);
        let result = authenticate_tes(&state, None, &headers, false).await;
        assert_eq!(result.is_ok(), accepted);
    }
}

#[tokio::test]
async fn rejects_restricted_basic() {
    let (_dir, state) = build_state().await;
    let mut access = issued_access(&state, Ulid::from_bytes([5u8; 16]));
    access.path_restrictions = Some(Vec::new());
    write_credential(&state, &access).await;

    let error = authenticate_tes(&state, None, &basic_headers(&access, TES_SECRET), false)
        .await
        .unwrap_err();
    assert_eq!(error.status, StatusCode::FORBIDDEN);
    // Task creation lets it in; `restricted_scope` bounds what it may start.
    let caller = authenticate_tes(&state, None, &basic_headers(&access, TES_SECRET), true).await;
    assert_eq!(caller.unwrap().auth.path_restrictions, Some(Vec::new()));
}

// A path-restricted caller starts work only inside its restrictions: every input and output an
// object of the group on this node, and no workspace.
#[tokio::test]
async fn restricted_scope_bounds() {
    use crate::jobs::JobRequestError;
    use aruna_core::structs::identity::auth::{PathRestriction, Permission};
    use aruna_core::structs::storage::blob::object_permission_path;

    let (_dir, state) = build_state().await;
    let (group, owner) = (
        Ulid::from_bytes([5u8; 16]),
        UserId::new(Ulid::from_parts(5, 5), realm()),
    );
    write_auth(&state, group, owner).await;
    let context = state.get_ctx();
    for bucket in ["src", "dest"] {
        aruna_runner::testing::seed_bucket(&context, bucket, group, owner, Vec::new()).await;
    }
    let other_group = Ulid::from_bytes([6u8; 16]);
    aruna_runner::testing::seed_bucket(&context, "foreign", other_group, owner, Vec::new()).await;
    let (spec, _) = map_execution_spec(&sample_task(group), None, ExecutionTarget::Realm).unwrap();
    let node = state.get_node_id();
    let object =
        |bucket: &str, key: &str| object_permission_path(realm(), group, node, bucket, key);
    let restricted = |rules: Vec<(String, Permission)>| AuthContext {
        user_id: owner,
        realm_id: realm(),
        path_restrictions: Some(
            (rules.into_iter())
                .map(|(pattern, permission)| PathRestriction {
                    pattern,
                    permission,
                })
                .collect(),
        ),
        session: None,
    };
    let inside = restricted(vec![
        (object("src", "data.csv"), Permission::READ),
        (format!("{}/**", object("dest", "out")), Permission::WRITE),
    ]);
    let scope = |auth: AuthContext, spec: ExecutionSpec, workspace: Option<&'static str>| {
        let state = state.clone();
        async move {
            let extras = aruna_core::request_policy::PolicyRequestExtras::rest();
            crate::jobs::restricted_scope(&state, &auth, &spec, workspace, extras).await
        }
    };
    let allowed = scope(inside.clone(), spec.clone(), None).await;
    assert!(allowed.is_ok(), "{allowed:?}");

    let workspace = scope(inside.clone(), spec.clone(), Some("dest")).await;
    assert!(matches!(workspace, Err(JobRequestError::Forbidden)));

    let narrow_output = restricted(vec![
        (object("src", "data.csv"), Permission::READ),
        (object("dest", "out/other.txt"), Permission::WRITE),
    ]);
    let refused = scope(narrow_output, spec.clone(), None).await;
    assert!(
        matches!(refused, Err(JobRequestError::Forbidden)),
        "{refused:?}"
    );

    let no_input = restricted(vec![(
        format!("{}/**", object("dest", "out")),
        Permission::WRITE,
    )]);
    let refused = scope(no_input, spec.clone(), None).await;
    assert!(
        matches!(refused, Err(JobRequestError::Forbidden)),
        "{refused:?}"
    );

    let mut remote = spec.clone();
    remote.inputs[0].source_node_id = Some(iroh::SecretKey::from_bytes(&[9u8; 32]).public());
    let refused = scope(inside.clone(), remote, None).await;
    assert!(
        matches!(refused, Err(JobRequestError::Forbidden)),
        "{refused:?}"
    );

    let mut foreign = spec;
    foreign.inputs[0].source = InputSource::S3 {
        bucket: "foreign".to_string(),
        key: "data.csv".to_string(),
        version_id: None,
    };
    let refused = scope(inside, foreign, None).await;
    assert!(
        matches!(refused, Err(JobRequestError::BadRequest)),
        "{refused:?}"
    );
}

#[tokio::test]
async fn creates_tagless_basic() {
    // Tagless auth reaches admission, then this holder-free fixture returns the expected 503.
    let (_dir, state) = build_state().await;
    let group = Ulid::from_bytes([5u8; 16]);
    let access = issued_access(&state, group);
    write_credential(&state, &access).await;
    write_auth(&state, group, access.user_identity).await;
    let context = state.get_ctx();
    aruna_runner::testing::seed_bucket(&context, "dest", group, access.user_identity, Vec::new())
        .await;
    let mut task = sample_task(group);
    task.tags.remove(GROUP_TAG_KEY);

    let (spec, workspace) = map_execution_spec(&task, Some(group), ExecutionTarget::Realm).unwrap();
    assert_eq!(spec.group_id, group);
    assert!(workspace.is_none());

    let response = create_task(
        State(state.clone()),
        Extension(None),
        Extension(None),
        basic_headers(&access, TES_SECRET),
        Json(task),
    )
    .await;
    assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
    let body = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .unwrap();
    let payload: serde_json::Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(payload["msg"], "job_placement_unavailable");
}

#[tokio::test]
async fn maps_target_modes() {
    // Neither target owns a bucket; a device refuses mounts, so a local
    // run snapshots the same objects instead.
    let (_dir, state) = build_state().await;
    let group = Ulid::from_bytes([5u8; 16]);
    let access = issued_access(&state, group);
    write_credential(&state, &access).await;
    write_auth(&state, group, access.user_identity).await;
    let context = state.get_ctx();
    aruna_runner::testing::seed_bucket(&context, "dest", group, access.user_identity, Vec::new())
        .await;

    let (spec, _) = map_execution_spec(&sample_task(group), None, ExecutionTarget::Realm).unwrap();
    assert_eq!(spec.inputs[0].mode, InputMode::Mount);
    assert_eq!(
        target_modes(ExecutionTarget::Realm),
        (InputMode::Mount, WorkspaceMode::None)
    );
    let (local, _) = map_execution_spec(&sample_task(group), None, ExecutionTarget::Local).unwrap();
    assert_eq!(local.inputs[0].mode, InputMode::Snapshot);
    assert_eq!(
        target_modes(ExecutionTarget::Local),
        (InputMode::Snapshot, WorkspaceMode::None)
    );

    // The handle-less fixture has no family holder, so 503 is the honest
    // outcome of a mapping that reached admission.
    let response = create_task(
        State(state.clone()),
        Extension(None),
        Extension(None),
        basic_headers(&access, TES_SECRET),
        Json(sample_task(group)),
    )
    .await;
    assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
}

/// The owner of `group` with the buckets `dest` and `open`, under the given DENY grant and realm
/// request policies.
async fn output_owner(
    state: &ServerState,
    group: Ulid,
    (denied, policies): (&str, Vec<RequestPolicy>),
) -> AuthContext {
    let context = state.get_ctx();
    let scope = (realm(), group, state.get_node_id());
    let owner =
        aruna_runner::testing::seed_open_access(&context, scope, denied, None, policies).await;
    for bucket in ["dest", "open"] {
        aruna_runner::testing::seed_bucket(&context, bucket, group, owner.user_id, Vec::new())
            .await;
    }
    owner
}

/// A realm request policy that refuses every write into the bucket `dest`.
fn dest_policy() -> RequestPolicy {
    RequestPolicy {
        policy_id: Ulid::from_parts(3, 3),
        name: "no-dest-writes".to_string(),
        kind: PolicyKind::Deny,
        when: None,
        expression: "permission == 'write' && path.endsWith('/dest')".to_string(),
        enabled: true,
    }
}

/// This realm server's node, whose network key `realm_server` uses.
fn server_node() -> aruna_core::id::NodeId {
    iroh::SecretKey::from_bytes(&[31; 32]).public()
}

/// A realm server with a network, so a realm task reaches the checks of its operation, and the
/// owner of `group` that `output_owner` seeds. No job family placement is configured.
async fn realm_server(
    group: Ulid,
    (denied, policies): (&str, Vec<RequestPolicy>),
) -> (tempfile::TempDir, Arc<ServerState>, AuthContext) {
    use aruna_core::structs::identity::auth::NodeCapabilities;
    use aruna_core::structs::identity::realm::RealmNodeKind;
    use aruna_p2p::NetHandle;
    use aruna_p2p::config::{DiscoveryMethod, NetConfig, RelayMethod};
    let dir = tempfile::tempdir().expect("temp dir");
    let storage = aruna_storage::storage::memory::MemoryStorage::open();
    let config = NetConfig {
        bind_addr: "127.0.0.1:0".parse().expect("bind addr"),
        secret_key: Some(iroh::SecretKey::from_bytes(&[31; 32])),
        realm_id: realm(),
        discovery_method: DiscoveryMethod::None,
        relay_method: RelayMethod::None,
        ..NetConfig::default()
    };
    let net = NetHandle::new(config, storage.clone())
        .await
        .expect("net handle");
    let mut context = aruna_runner::testing::test_context(storage);
    context.net_handle = Some(net);
    let state = ServerState::new(
        Arc::new(context),
        realm(),
        server_node(),
        NodeCapabilities::user_node(realm()).expect("capabilities"),
        false,
        None,
        aruna_runner::jobs::runtime::JobsRuntime::new(),
    )
    .await;
    let owner = output_owner(&state, group, (denied, policies.clone())).await;
    // The seed wrote a realm config without nodes; this node joins it as a realm server.
    let mut realm_config = RealmConfigDocument::new(realm(), Vec::new(), 1);
    realm_config.request_policies = policies;
    realm_config.ensure_node(server_node(), RealmNodeKind::Server);
    let actor = Actor {
        node_id: server_node(),
        user_id: owner.user_id,
        realm_id: realm(),
    };
    let event = state
        .get_ctx()
        .storage_handle
        .send_storage_effect(StorageEffect::Write {
            key_space: REALM_CONFIG_KEYSPACE,
            key: realm().as_bytes().to_vec().into(),
            value: realm_config.to_bytes(&actor).unwrap().into(),
            txn_id: None,
        })
        .await;
    assert!(matches!(
        event,
        aruna_core::events::Event::Storage(aruna_core::events::StorageEvent::WriteResult { .. })
    ));
    (dir, Arc::new(state), owner)
}

/// Creates `task` as `owner` and answers its status and TES payload.
async fn created(
    state: Arc<ServerState>,
    owner: AuthContext,
    task: TesTask,
) -> (StatusCode, serde_json::Value) {
    let response = create_task(
        State(state),
        Extension(Some(owner)),
        Extension(None),
        HeaderMap::new(),
        Json(task),
    )
    .await;
    let status = response.status();
    let body = to_bytes(response.into_body(), usize::MAX).await.unwrap();
    (status, serde_json::from_slice(&body).unwrap())
}

/// The sample task without its input, so the realm run's output check decides it.
fn output_task(group: Ulid, url: &str) -> TesTask {
    let mut task = sample_task(group);
    task.inputs.clear();
    task.outputs[0].url = Some(url.to_string());
    task
}

/// Registers `bucket` as a table bucket on the node.
async fn register_table(state: &ServerState, bucket: &str, created_by: UserId) {
    use aruna_core::keyspaces::TABLE_BUCKET_KEYSPACE;
    use aruna_core::structs::storage::table_bucket::{TableBucket, bucket_key};
    let row = TableBucket {
        incarnation: 1,
        created_at_ms: 1,
        created_by,
    };
    let effect = StorageEffect::Write {
        key_space: TABLE_BUCKET_KEYSPACE,
        key: bucket_key(bucket).into(),
        value: row.to_bytes().unwrap().into(),
        txn_id: None,
    };
    let context = state.get_ctx();
    let _ = context.storage_handle.send_storage_effect(effect).await;
}

/// `owner` narrowed to its group on the realm server and to the folder `out` of `dest`.
fn folder_only(owner: &AuthContext, group: Ulid) -> AuthContext {
    use aruna_core::structs::identity::auth::{PathRestriction, Permission};
    use aruna_core::structs::storage::blob::{group_permission_path, object_permission_path};
    let folder = object_permission_path(realm(), group, server_node(), "dest", "out");
    let patterns = [
        group_permission_path(realm(), group, server_node()),
        format!("{folder}/**"),
    ];
    let mut narrowed = owner.clone();
    narrowed.path_restrictions = Some(
        (patterns.into_iter())
            .map(|pattern| PathRestriction {
                pattern,
                permission: Permission::WRITE,
            })
            .collect(),
    );
    narrowed
}

// A caller kept from writing into an output bucket, by a DENY grant or by a request policy, is
// refused by the run's operation, also with a credential narrowed to a folder of the bucket, and
// TES answers the 403 that REST and MCP give. The answer never tells that it is a table bucket.
#[tokio::test]
async fn refuses_unwritable_output() {
    use aruna_core::structs::storage::blob::bucket_permission_path;

    let group = Ulid::from_bytes([5u8; 16]);
    let denied = bucket_permission_path(realm(), group, server_node(), "dest");
    for refusal in [
        (denied.as_str(), Vec::new()),
        ("none/**", vec![dest_policy()]),
    ] {
        for (narrowed, table) in [(false, false), (true, false), (false, true), (true, true)] {
            let (_dir, state, owner) = realm_server(group, refusal.clone()).await;
            if table {
                register_table(&state, "dest", owner.user_id).await;
            }
            let owner = match narrowed {
                true => folder_only(&owner, group),
                false => owner,
            };
            let task = output_task(group, "s3://dest/out/report.txt");
            let (status, payload) = created(state, owner, task).await;
            assert_eq!(status, StatusCode::FORBIDDEN, "narrowed: {narrowed}");
            assert_eq!(payload["status_code"], 403);
            assert_eq!(payload["msg"], "forbidden", "narrowed: {narrowed}");
        }
    }
}

// A credential narrowed to a folder passes the bucket's checks for an output in that folder and
// reaches the unconfigured job family placement, and is refused an output outside the folder.
#[tokio::test]
async fn restricted_folder_output() {
    let group = Ulid::from_bytes([5u8; 16]);
    let (_dir, state, owner) = realm_server(group, ("none/**", Vec::new())).await;
    let narrowed = folder_only(&owner, group);
    let inside = output_task(group, "s3://dest/out/report.txt");
    let (status, payload) = created(state.clone(), narrowed.clone(), inside).await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(payload["msg"], "job_placement_unavailable");
    let outside = output_task(group, "s3://dest/other/report.txt");
    let (status, payload) = created(state, narrowed, outside).await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    assert_eq!(payload["status_code"], 403);
}

// An output bucket this node does not record is the caller's error, in the TES error format.
#[tokio::test]
async fn refuses_unknown_bucket() {
    let group = Ulid::from_bytes([5u8; 16]);
    let (_dir, state, owner) = realm_server(group, ("none/**", Vec::new())).await;
    let task = output_task(group, "s3://missing/out/report.txt");
    let (status, payload) = created(state, owner, task).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(payload["msg"], "s3://missing: output bucket not found");
}

// A result of a single job in a distributed bucket is refused before the job runs, over TES and by
// the admission that REST and MCP share, with a text that names the bucket and the way out.
#[tokio::test]
async fn refuses_distributed_output() {
    use aruna_core::keyspaces::S3_BUCKET_KEYSPACE;
    use aruna_core::structs::storage::blob::BucketInfo;
    use aruna_core::structs::storage::format::Compression;
    use aruna_ops_data::distribution::test_record::{binding, record};

    let group = Ulid::from_bytes([5u8; 16]);
    let (_dir, state, owner) = realm_server(group, ("none/**", Vec::new())).await;
    let info = BucketInfo {
        group_id: group,
        created_at: SystemTime::UNIX_EPOCH,
        created_by: owner.user_id,
        cors_configuration: None,
        storage_routing: Vec::new(),
        placement_policies: Vec::new(),
        placement_policy_generation: 0,
        compression: Compression::Off,
        distribution: Some(binding(&record(true).0, 1, 5)),
    };
    let storage = &state.get_ctx().storage_handle;
    let row = info.to_bytes().unwrap();
    aruna_runner::testing::write_value(storage, S3_BUCKET_KEYSPACE, b"spire".to_vec(), row).await;

    let task = output_task(group, "s3://spire/out/report.txt");
    let (status, payload) = created(state.clone(), owner.clone(), task).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{payload}");
    let text = payload["msg"].as_str().unwrap();
    assert!(
        text.contains("s3://spire is a distributed bucket"),
        "{text}"
    );
    let command = serde_json::from_value(serde_json::json!({
        "group_id": group.to_string(),
        "image": "alpine:3",
        "outputs": [{
            "container_path": "/out/report.txt", "dest_key": "report.txt", "bucket": "spire",
        }],
    }))
    .unwrap();
    let extras = aruna_core::request_policy::PolicyRequestExtras::rest();
    let refused = crate::jobs::admit_execution(&state, Some(owner), None, command, extras).await;
    let refused = ServerError::from(refused.expect_err("the job is refused"));
    assert_eq!(refused.status_code(), StatusCode::BAD_REQUEST);
    assert_eq!(refused.public_message(), text);
}

// A bucket of another group, a table bucket among them, answers exactly as one this node does not
// record, so the caller learns neither that it exists nor what it is, also beside a missing bucket.
#[tokio::test]
async fn hides_foreign_buckets() {
    use aruna_runner::testing::seed_bucket;

    let (group, other) = (Ulid::from_bytes([5u8; 16]), Ulid::from_bytes([6u8; 16]));
    for (beside, named) in [(false, "lake"), (true, "aaa")] {
        let mut answers = Vec::new();
        for (foreign, table) in [(false, false), (true, false), (true, true)] {
            let (_dir, state, owner) = realm_server(group, ("none/**", Vec::new())).await;
            let context = state.get_ctx();
            if foreign {
                seed_bucket(&context, "lake", other, owner.user_id, Vec::new()).await;
            }
            if table {
                register_table(&state, "lake", owner.user_id).await;
            }
            let mut task = output_task(group, "s3://lake/out/report.txt");
            if beside {
                task.outputs.push(TesOutput {
                    url: Some("s3://aaa/out/other.txt".to_string()),
                    path: "/out/other.txt".to_string(),
                    ..Default::default()
                });
            }
            answers.push(created(state, owner, task).await);
        }
        let absent = &answers[0];
        assert_eq!(absent.0, StatusCode::BAD_REQUEST);
        let text = format!("s3://{named}: output bucket not found");
        assert_eq!(absent.1["msg"], text);
        assert_eq!(answers[1], *absent);
        assert_eq!(answers[2], *absent);
    }
}

// The same owner names a bucket it may write, and the task passes the check and reaches the job
// family placement, which this realm leaves unconfigured, so it answers 503.
#[tokio::test]
async fn accepts_writable_output() {
    let group = Ulid::from_bytes([5u8; 16]);
    let (_dir, state, owner) = realm_server(group, ("none/**", vec![dest_policy()])).await;
    let task = output_task(group, "s3://open/out/report.txt");
    let (status, payload) = created(state, owner, task).await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(payload["msg"], "job_placement_unavailable");
}

#[tokio::test]
async fn basic_scopes_tasks() {
    let (_dir, state) = build_state().await;
    let owner = user(2);
    let group = Ulid::from_bytes([5u8; 16]);
    let sibling = Ulid::from_bytes([6u8; 16]);
    let access = issued_access(&state, group);
    write_credential(&state, &access).await;
    let headers = basic_headers(&access, TES_SECRET);
    let caller = authenticate_tes(&state, None, &headers, false)
        .await
        .unwrap();
    assert_eq!(caller.auth.user_id, owner);
    assert_eq!(caller.credential_group, Some(group));

    let visible_id = JobId::from_bytes([9u8; 16]);
    let hidden_id = JobId::from_bytes([10u8; 16]);
    for (job_id, group_id) in [(visible_id, group), (hidden_id, sibling)] {
        let (spec, _) =
            map_execution_spec(&sample_task(group_id), None, ExecutionTarget::Realm).unwrap();
        insert_job(&state.get_ctx(), &execution_record(job_id, owner, spec))
            .await
            .unwrap();
    }

    let visible = get_task(
        State(state.clone()),
        Extension(None),
        Extension(None),
        ConnectInfo("127.0.0.1:1".parse().unwrap()),
        None,
        headers.clone(),
        Path(visible_id.to_string()),
        Query(ViewQuery::default()),
    )
    .await;
    assert_eq!(visible.status(), StatusCode::OK);
    let hidden = get_task(
        State(state.clone()),
        Extension(None),
        Extension(None),
        ConnectInfo("127.0.0.1:1".parse().unwrap()),
        None,
        headers.clone(),
        Path(hidden_id.to_string()),
        Query(ViewQuery::default()),
    )
    .await;
    assert_eq!(hidden.status(), StatusCode::NOT_FOUND);

    let hidden_cancel = cancel_task(
        State(state.clone()),
        Extension(None),
        Extension(None),
        headers.clone(),
        Path(format!("{hidden_id}:cancel")),
    )
    .await;
    assert_eq!(hidden_cancel.status(), StatusCode::NOT_FOUND);
    let visible_cancel = cancel_task(
        State(state.clone()),
        Extension(None),
        Extension(None),
        headers.clone(),
        Path(format!("{visible_id}:cancel")),
    )
    .await;
    assert_eq!(visible_cancel.status(), StatusCode::OK);

    let listed = list_tasks(
        State(state),
        Extension(None),
        ConnectInfo("127.0.0.1:1".parse().unwrap()),
        None,
        headers,
        RawQuery(None),
        Query(ListTasksQuery::default()),
    )
    .await;
    assert_eq!(listed.status(), StatusCode::OK);
    let body = axum::body::to_bytes(listed.into_body(), usize::MAX)
        .await
        .unwrap();
    let page: TesTasksResponse = serde_json::from_slice(&body).unwrap();
    assert_eq!(page.tasks.len(), 1);
    assert_eq!(page.tasks[0].id, Some(visible_id.to_string()));
}

#[tokio::test]
async fn lists_zero_pagesize() {
    // page_size=0 must fall back to the default, not report an empty page.
    let (_dir, state) = build_state().await;
    let owner = user(2);
    let group = Ulid::from_bytes([5u8; 16]);
    let access = issued_access(&state, group);
    write_credential(&state, &access).await;
    let headers = basic_headers(&access, TES_SECRET);
    let (spec, _) = map_execution_spec(&sample_task(group), None, ExecutionTarget::Realm).unwrap();
    insert_job(
        &state.get_ctx(),
        &execution_record(JobId::from_bytes([9u8; 16]), owner, spec),
    )
    .await
    .unwrap();

    let listed = list_tasks(
        State(state),
        Extension(None),
        ConnectInfo("127.0.0.1:1".parse().unwrap()),
        None,
        headers,
        RawQuery(None),
        Query(ListTasksQuery {
            page_size: Some(0),
            ..Default::default()
        }),
    )
    .await;
    assert_eq!(listed.status(), StatusCode::OK);
    let body = axum::body::to_bytes(listed.into_body(), usize::MAX)
        .await
        .unwrap();
    let page: TesTasksResponse = serde_json::from_slice(&body).unwrap();
    assert_eq!(page.tasks.len(), 1);
}

#[tokio::test]
async fn lists_derived_tags() {
    let (_dir, state) = build_state().await;
    let owner = user(2);
    let group = Ulid::from_bytes([5u8; 16]);
    let access = issued_access(&state, group);
    write_credential(&state, &access).await;
    let headers = basic_headers(&access, TES_SECRET);
    let target = JobId::from_bytes([9u8; 16]);
    for job_id in [
        JobId::from_bytes([8u8; 16]),
        target,
        JobId::from_bytes([10u8; 16]),
    ] {
        let (spec, _) =
            map_execution_spec(&sample_task(group), None, ExecutionTarget::Realm).unwrap();
        insert_job(&state.get_ctx(), &execution_record(job_id, owner, spec))
            .await
            .unwrap();
    }

    let raw_query = format!("tag_key=aruna-engine.org%2Fjob-id&tag_value={target}");
    let listed = list_tasks(
        State(state),
        Extension(None),
        ConnectInfo("127.0.0.1:1".parse().unwrap()),
        None,
        headers,
        RawQuery(Some(raw_query)),
        Query(ListTasksQuery {
            view: Some("BASIC".to_string()),
            page_size: Some(1),
            ..Default::default()
        }),
    )
    .await;
    assert_eq!(listed.status(), StatusCode::OK);
    let body = axum::body::to_bytes(listed.into_body(), usize::MAX)
        .await
        .unwrap();
    let page: TesTasksResponse = serde_json::from_slice(&body).unwrap();
    assert_eq!(page.tasks.len(), 1);
    assert_eq!(page.tasks[0].id, Some(target.to_string()));
    assert_eq!(
        page.tasks[0].tags.get(ID_TAG_KEY),
        Some(&target.to_string())
    );
    assert!(page.next_page_token.is_none());
}

#[tokio::test]
async fn lists_state_pages() {
    // A state filter scans projected records and still fills one-task pages.
    let (_dir, state) = build_state().await;
    let owner = user(2);
    let group = Ulid::from_bytes([5u8; 16]);
    let access = issued_access(&state, group);
    write_credential(&state, &access).await;
    for (byte, job_state) in [
        (8u8, JobState::Running),
        (9, JobState::Queued),
        (10, JobState::Running),
    ] {
        let (spec, _) =
            map_execution_spec(&sample_task(group), None, ExecutionTarget::Realm).unwrap();
        let mut record = execution_record(JobId::from_bytes([byte; 16]), owner, spec);
        record.state = job_state;
        insert_job(&state.get_ctx(), &record).await.unwrap();
    }

    let mut page_token = None;
    let mut listed_ids = Vec::new();
    loop {
        let listed = list_tasks(
            State(state.clone()),
            Extension(None),
            ConnectInfo("127.0.0.1:1".parse().unwrap()),
            None,
            basic_headers(&access, TES_SECRET),
            RawQuery(None),
            Query(ListTasksQuery {
                state: Some("RUNNING".to_string()),
                page_size: Some(1),
                page_token: page_token.clone(),
                ..Default::default()
            }),
        )
        .await;
        assert_eq!(listed.status(), StatusCode::OK);
        let body = axum::body::to_bytes(listed.into_body(), usize::MAX)
            .await
            .unwrap();
        let page: TesTasksResponse = serde_json::from_slice(&body).unwrap();
        assert_eq!(page.tasks.len(), 1);
        assert_eq!(page.tasks[0].state, Some(TesState::Running));
        listed_ids.extend(page.tasks.into_iter().filter_map(|task| task.id));
        page_token = page.next_page_token;
        if page_token.is_none() {
            break;
        }
    }
    listed_ids.sort();
    let mut expected = [8u8, 10].map(|byte| JobId::from_bytes([byte; 16]).to_string());
    expected.sort();
    assert_eq!(listed_ids, expected);
}

#[tokio::test]
async fn lists_skips_pruned() {
    // A job pruned after the run list was read must not fail the whole page with its tombstone.
    let (_dir, state) = build_state().await;
    let owner = user(2);
    let group = Ulid::from_bytes([5u8; 16]);
    let access = issued_access(&state, group);
    write_credential(&state, &access).await;
    let (pruned, kept) = (JobId::from_bytes([8u8; 16]), JobId::from_bytes([9u8; 16]));
    for job_id in [pruned, kept] {
        let (spec, _) =
            map_execution_spec(&sample_task(group), None, ExecutionTarget::Realm).unwrap();
        insert_job(&state.get_ctx(), &execution_record(job_id, owner, spec))
            .await
            .unwrap();
    }
    let family = JobFamilyId {
        submission_id: SubmissionId([1u8; 32]),
        request_digest: [2u8; 32],
    };
    let tombstone = FamilyTombstone {
        pruned_at_ms: 1,
        last_record_ms: 1,
        finished: true,
        created_by: Some(owner),
        aliases: vec![pruned],
    };
    for (key_space, key, value) in [
        (
            FAMILY_ALIAS_KEYSPACE,
            alias_key(pruned, &family),
            Vec::new(),
        ),
        (
            FAMILY_TOMBSTONE_KEYSPACE,
            family_prefix(&family),
            record_rows::to_bytes(&tombstone).unwrap(),
        ),
    ] {
        let _ = state
            .get_ctx()
            .storage_handle
            .send_storage_effect(StorageEffect::Write {
                key_space,
                key,
                value: value.into(),
                txn_id: None,
            })
            .await;
    }
    let owner_auth = auth_for(owner).unwrap();
    let route = family_report(&state.get_ctx(), &owner_auth, pruned).await;
    assert!(matches!(route, Some(Err(JobRouteError::Pruned))));

    let listed = list_tasks(
        State(state),
        Extension(None),
        ConnectInfo("127.0.0.1:1".parse().unwrap()),
        None,
        basic_headers(&access, TES_SECRET),
        RawQuery(None),
        Query(ListTasksQuery::default()),
    )
    .await;
    assert_eq!(listed.status(), StatusCode::OK);
    let body = axum::body::to_bytes(listed.into_body(), usize::MAX)
        .await
        .unwrap();
    let page: TesTasksResponse = serde_json::from_slice(&body).unwrap();
    let ids: Vec<_> = page.tasks.into_iter().filter_map(|task| task.id).collect();
    assert_eq!(ids, vec![kept.to_string()]);
}

#[tokio::test]
async fn get_resolves() {
    let (_dir, state) = build_state().await;
    let owner = user(2);
    let (spec, _) = map_execution_spec(
        &sample_task(Ulid::from_bytes([5u8; 16])),
        None,
        ExecutionTarget::Realm,
    )
    .unwrap();
    let job_id = JobId::from_bytes([9u8; 16]);
    insert_job(&state.get_ctx(), &execution_record(job_id, owner, spec))
        .await
        .unwrap();

    let response = get_task(
        State(state.clone()),
        Extension(auth_for(owner)),
        Extension(None),
        ConnectInfo("127.0.0.1:1".parse().unwrap()),
        None,
        HeaderMap::new(),
        Path(job_id.to_string()),
        Query(ViewQuery {
            view: Some("BASIC".to_string()),
        }),
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);

    // A foreign caller cannot see it.
    let foreign = get_task(
        State(state.clone()),
        Extension(auth_for(user(3))),
        Extension(None),
        ConnectInfo("127.0.0.1:1".parse().unwrap()),
        None,
        HeaderMap::new(),
        Path(job_id.to_string()),
        Query(ViewQuery::default()),
    )
    .await;
    assert_eq!(foreign.status(), StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn cancel_maps_through() {
    let (_dir, state) = build_state().await;
    let owner = user(2);
    let (spec, _) = map_execution_spec(
        &sample_task(Ulid::from_bytes([5u8; 16])),
        None,
        ExecutionTarget::Realm,
    )
    .unwrap();
    let job_id = JobId::from_bytes([9u8; 16]);
    insert_job(&state.get_ctx(), &execution_record(job_id, owner, spec))
        .await
        .unwrap();

    let ok = cancel_task(
        State(state.clone()),
        Extension(auth_for(owner)),
        Extension(None),
        HeaderMap::new(),
        Path(format!("{job_id}:cancel")),
    )
    .await;
    assert_eq!(ok.status(), StatusCode::OK);
    let body = to_bytes(ok.into_body(), usize::MAX).await.unwrap();
    assert_eq!(body.as_ref(), b"{}");

    // Missing the action suffix is a bad request.
    let bad = cancel_task(
        State(state.clone()),
        Extension(auth_for(owner)),
        Extension(None),
        HeaderMap::new(),
        Path(job_id.to_string()),
    )
    .await;
    assert_eq!(bad.status(), StatusCode::BAD_REQUEST);
}

#[test]
fn service_info_shape() {
    let info = TesServiceType {
        group: "org.ga4gh",
        artifact: "tes",
        version: TES_VERSION.to_string(),
    };
    assert_eq!(info.artifact, "tes");
    assert_eq!(info.version, "1.1.0");
}

#[test]
fn openapi_has_tes() {
    let openapi = aruna_api::openapi::ApiDoc::openapi();
    assert!(
        openapi
            .paths
            .paths
            .contains_key("/ga4gh/tes/v1/service-info")
    );
    assert!(openapi.paths.paths.contains_key("/ga4gh/tes/v1/tasks"));
    assert!(openapi.paths.paths.contains_key("/ga4gh/tes/v1/tasks/{id}"));
    assert!(
        openapi
            .components
            .is_some_and(|components| components.security_schemes.contains_key("basic_auth"))
    );
}

#[test]
fn projects_input_identity() {
    // A finished task names each input by the node and version the run captured, as a
    // submission accepts it, so saving or repeating it reads the same data.
    let (holder, version) = (node_id(), Ulid::from_bytes([31u8; 16]));
    let spec = ExecutionSpec {
        group_id: Ulid::from_bytes([5u8; 16]),
        name: None,
        description: None,
        tags: BTreeMap::new(),
        image: "img".to_string(),
        entrypoint: None,
        command: vec!["true".to_string()],
        workdir: None,
        env: BTreeMap::new(),
        resources: ComputeResources::default(),
        executor_constraint: None,
        backend: None,
        inputs: Vec::new(),
        file_outputs: Vec::new(),
        workspace_outputs: Vec::new(),
        output_prefixes: Vec::new(),
        collision_policy: Default::default(),
        target_node_id: None,
        table_job: None,
    };
    let spec = ExecutionSpec {
        inputs: vec![InputSelection {
            source: InputSource::S3 {
                bucket: "src".to_string(),
                key: "in/data.csv".to_string(),
                version_id: None,
            },
            source_node_id: None,
            dest_key: "in/data.csv".to_string(),
            mode: InputMode::Snapshot,
            container_path: Some("/in/data.csv".to_string()),
            name: None,
            description: None,
        }],
        ..spec
    };
    let mut record = execution_record(JobId::from_bytes([6u8; 16]), user(2), spec);
    let unpinned = project_task(
        &record,
        &TaskDetails::default(),
        TesView::Basic,
        ("http://x", realm()),
    );
    assert_eq!(
        unpinned.inputs[0].url.as_deref(),
        Some("s3://src/in/data.csv")
    );
    record.captured_inputs = vec![aruna_core::structs::execution::job::input::CapturedInput {
        destination_key: "in/data.csv".to_string(),
        source_node_id: holder,
        version_id: version,
        content: aruna_core::structs::execution::job::input::InputContent::Blake3([1; 32]),
        bytes: 1,
        policies: Vec::new(),
        source_group_id: Ulid::from_bytes([5u8; 16]),
        public: false,
        link: None,
        source_pin: None,
        database: None,
        releases: Vec::new(),
        releases_complete: false,
        grant: None,
        served_by: None,
    }];
    let task = project_task(
        &record,
        &TaskDetails::default(),
        TesView::Basic,
        ("http://x", realm()),
    );
    let url = task.inputs[0].url.clone().expect("an input url");
    let arn = VersionedObjectArn::new(realm(), holder, "src", "in/data.csv", version).unwrap();
    assert_eq!(url, arn.to_string());
    let (source, node) = parse_input_url(&url).unwrap();
    assert_eq!(node, Some(holder));
    assert_eq!(
        source,
        InputSource::S3 {
            bucket: "src".to_string(),
            key: "in/data.csv".to_string(),
            version_id: Some(version.to_string()),
        }
    );
}

#[test]
fn maps_backend_tag() {
    // The compute backend tag names the backend a task runs on and is reported back.
    let group = Ulid::from_bytes([5u8; 16]);
    let mut task = sample_task(group);
    task.tags.insert(
        "aruna-engine.org/compute-backend".to_string(),
        "lab".to_string(),
    );
    let (spec, _) = map_execution_spec(&task, None, ExecutionTarget::Realm).unwrap();
    assert_eq!(spec.backend.as_deref(), Some("lab"));
    let projected = project_tags(&spec);
    let tag = projected.get("aruna-engine.org/compute-backend");
    assert_eq!(tag.map(String::as_str), Some("lab"));
}

#[test]
fn rejects_strict_parameters() {
    let group = Ulid::from_bytes([5u8; 16]);
    let mut value = serde_json::to_value(sample_task(group)).unwrap();
    value["resources"]["backend_parameters"] = serde_json::json!({ "queue": "x" });
    value["resources"]["backend_parameters_strict"] = serde_json::json!(true);
    let strict: TesTask = serde_json::from_value(value.clone()).unwrap();
    let error = map_execution_spec(&strict, None, ExecutionTarget::Realm)
        .expect_err("strict backend_parameters must be refused");
    assert_eq!(error.status, StatusCode::BAD_REQUEST);

    value["resources"]["backend_parameters_strict"] = serde_json::json!(false);
    let relaxed: TesTask = serde_json::from_value(value).unwrap();
    assert!(map_execution_spec(&relaxed, None, ExecutionTarget::Realm).is_ok());
}

#[test]
fn resubmits_nextflow_task() {
    let group = Ulid::from_bytes([5u8; 16]);
    let mut task = sample_task(group);
    task.outputs[0].path = "/work/.exitcode".to_string();
    task.outputs[0].url = Some("s3://dest/work/ab/cd/.exitcode".to_string());
    let (spec, _) = map_execution_spec(&task, None, ExecutionTarget::Realm).unwrap();
    let record = execution_record(JobId::from_bytes([7u8; 16]), user(2), spec);
    let mut projected = project_task(
        &record,
        &TaskDetails::default(),
        TesView::Full,
        ("http://x", realm()),
    );
    projected.id = None;
    projected.state = None;
    projected.logs.clear();
    projected.creation_time = None;
    for key in DERIVED_TAG_KEYS {
        projected.tags.remove(key);
    }
    let (again, _) = map_execution_spec(&projected, None, ExecutionTarget::Realm).unwrap();
    let added = again
        .file_outputs
        .iter()
        .filter(|output| output.container_path == "/work/.command.{en[v],trac[e]}")
        .count();
    assert_eq!(added, 1);
}

#[test]
fn projects_directory_input() {
    let group = Ulid::from_bytes([5u8; 16]);
    let mut task = sample_task(group);
    task.inputs = vec![TesInput {
        url: Some("s3://src/reads".to_string()),
        path: "/in/reads".to_string(),
        kind: TesFileType::Directory,
        ..Default::default()
    }];
    let (spec, _) = map_execution_spec(&task, None, ExecutionTarget::Realm).unwrap();
    assert_eq!(spec.inputs[0].dest_key, "in/reads/");
    let record = execution_record(JobId::from_bytes([7u8; 16]), user(2), spec);
    let mut projected = project_task(
        &record,
        &TaskDetails::default(),
        TesView::Full,
        ("http://x", realm()),
    );
    assert_eq!(projected.inputs[0].kind, TesFileType::Directory);
    projected.id = None;
    projected.state = None;
    projected.logs.clear();
    projected.creation_time = None;
    for key in DERIVED_TAG_KEYS {
        projected.tags.remove(key);
    }
    let (again, _) = map_execution_spec(&projected, None, ExecutionTarget::Realm).unwrap();
    assert_eq!(again.inputs[0].dest_key, "in/reads/");
}
