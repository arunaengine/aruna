//! Tests the workflow tools through the MCP server: listing, refused bodies and unknown runs.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::*;
use crate::mcp::caller;
use crate::tests::distributed::node_state;
use crate::tests::routes::test_state;
use aruna_core::structs::identity::auth::NodeCapabilities;
use aruna_core::workflow::{WorkflowAnswer, WorkflowEffect, WorkflowHost};
use aruna_workflow_contract::{PreflightKind, PreflightResult};
use std::sync::Arc;

/// A workflow runtime that finds every workflow and its values good and starts nothing.
struct Checks;

#[async_trait::async_trait]
impl WorkflowHost for Checks {
    async fn serve(&self, effect: WorkflowEffect) -> WorkflowAnswer {
        let WorkflowEffect::Preflight(kind) = effect else {
            return effect.unavailable();
        };
        WorkflowAnswer::Preflight(Ok(match kind {
            PreflightKind::Check { .. } => PreflightResult::Check {
                runnable: true,
                report_json: json!({"language": "cwl", "parts": [], "problems": []}),
                images: Vec::new(),
            },
            PreflightKind::ValidateValues { .. } => PreflightResult::ValidateValues {
                valid: true,
                response_json: json!({"diagnostics": []}),
            },
            other => return WorkflowEffect::Preflight(other).unavailable(),
        }))
    }
}

fn code(result: CallToolResult) -> serde_json::Value {
    result.structured_content.expect("a structured error")["code"].clone()
}

// The tools answer what the REST routes answer: a list, a refused body with the field it
// misses, and an unknown run that is not found.
#[tokio::test]
async fn serves_workflow_tools() {
    let node = node_state().await;
    let server = McpServer::new(node.state.clone());
    let owner = caller(&node.owner);

    let input = ListWorkflowsInput {
        group_id: Some(node.group_id.to_string()),
        q: None,
        cursor: None,
    };
    let listed = server.list_workflows(Extension(owner.clone()), Parameters(input));
    let listed = listed.await.unwrap().0.0;
    assert_eq!(listed["items"], json!([]), "{listed}");

    let body = BodyInput {
        body: JsonPayload(json!({"group_id": node.group_id.to_string()})),
    };
    let refused = server.start_workflow_run(Extension(owner.clone()), Parameters(body));
    let Err(refused) = refused.await else {
        panic!("a body without workflow_id is refused");
    };
    assert_eq!(code(refused.clone()), "Bad request");
    let text = format!("{:?}", refused.content);
    assert!(text.contains("workflow_id"), "{text}");

    let input = RunInput {
        run_id: ulid::Ulid::from_parts(9, 9).to_string(),
    };
    let missing = server.get_workflow_run(Extension(owner), Parameters(input));
    let Err(missing) = missing.await else {
        panic!("an unknown run is not found");
    };
    assert_eq!(code(missing), "Not found");
}

// The run and tool lists answer pages, a refused source names its field, and an unknown run
// cannot be repeated or resumed.
#[tokio::test]
async fn serves_lifecycle_tools() {
    let node = node_state().await;
    let server = McpServer::new(node.state.clone());
    let owner = || Extension(caller(&node.owner));

    let runs = ListRunsInput {
        group_id: Some(node.group_id.to_string()),
        ..ListRunsInput::default()
    };
    let runs = server.list_workflow_runs(owner(), Parameters(runs));
    assert_eq!(runs.await.unwrap().0.0["items"], json!([]));
    let tools = server.list_workflow_tools(owner(), Parameters(ListToolsInput::default()));
    assert!(tools.await.unwrap().0.0["items"].is_array());
    let curation = ListToolsInput {
        curation: Some("trusted".to_string()),
        ..ListToolsInput::default()
    };
    let refused = server.list_workflow_tools(owner(), Parameters(curation));
    assert_eq!(code(crate::mcp::refused(refused.await)), "Bad request");

    let body = BodyInput {
        body: JsonPayload(json!({"group_id": node.group_id.to_string()})),
    };
    let refused = server.create_workflow(owner(), Parameters(body));
    let refused = crate::mcp::refused(refused.await);
    assert_eq!(code(refused.clone()), "Bad request");
    assert!(format!("{:?}", refused.content).contains("name"));

    let run = || RunInput {
        run_id: ulid::Ulid::from_parts(9, 9).to_string(),
    };
    let repeated = server.repeat_workflow_run(owner(), Parameters(run()));
    assert_eq!(code(crate::mcp::refused(repeated.await)), "Not found");
    let resumed = server.resume_workflow_run(owner(), Parameters(run()));
    assert_eq!(code(crate::mcp::refused(resumed.await)), "Not found");
}

#[tokio::test]
async fn inspect_returns_form() {
    use crate::tests::distributed::write;
    use aruna_core::keyspaces::{
        WORKFLOW_KEYSPACE, WORKFLOW_SOURCE_KEYSPACE, WORKFLOW_VERSION_KEYSPACE,
    };
    use aruna_core::structs::execution::workflow::{
        StoredFile, StoredWorkflowLanguage, WorkflowFiles, WorkflowInspection, WorkflowRecord,
        WorkflowVersionRecord, WorkflowVisibility, version_key, workflow_key,
    };
    use aruna_ops_work::workflows::{CheckReport, GraphView};
    use std::collections::BTreeMap;

    let node = node_state().await;
    let server = McpServer::new(node.state.clone());
    let workflow_id = ulid::Ulid::generate();
    let source_text = "cwlVersion: v1.2\nclass: CommandLineTool\nbaseCommand: echo\n";
    let schema = json!({
        "type": "object",
        "required": ["message"],
        "properties": {"message": {"type": "string"}}
    });
    let workflow = WorkflowRecord {
        workflow_id,
        group_id: node.group_id,
        name: "hello".into(),
        description: None,
        language: StoredWorkflowLanguage::Cwl,
        visibility: WorkflowVisibility::Group,
        version_count: 1,
        edam_formats: Vec::new(),
        created_by: node.owner.user_id,
        created_at_ms: 1,
        updated_at_ms: 1,
        automation_id: None,
    };
    let version = WorkflowVersionRecord {
        workflow_id,
        version: 1,
        language: StoredWorkflowLanguage::Cwl,
        entrypoint: "hello.cwl".into(),
        files: vec!["hello.cwl".into()],
        commit: None,
        digest: "sha256:00".into(),
        created_by: node.owner.user_id,
        created_at_ms: 1,
        message: None,
        uwe_yaml: None,
        images: BTreeMap::new(),
        inspection: WorkflowInspection {
            check: Some(serde_json::to_string(&CheckReport::default()).unwrap()),
            schema: Some(schema.to_string()),
            graph: Some(serde_json::to_string(&GraphView::default()).unwrap()),
            tools: None,
        },
    };
    let files = WorkflowFiles {
        files: vec![StoredFile {
            path: "hello.cwl".into(),
            content: source_text.as_bytes().to_vec(),
            executable: false,
        }],
    };
    write(
        &node.state,
        WORKFLOW_KEYSPACE,
        workflow_key(workflow_id).to_vec(),
        workflow.to_bytes().unwrap(),
    )
    .await;
    write(
        &node.state,
        WORKFLOW_VERSION_KEYSPACE,
        version_key(workflow_id, 1).to_vec(),
        version.to_bytes().unwrap(),
    )
    .await;
    write(
        &node.state,
        WORKFLOW_SOURCE_KEYSPACE,
        version_key(workflow_id, 1).to_vec(),
        files.to_bytes().unwrap(),
    )
    .await;

    let input = VersionInput {
        workflow_id: workflow_id.to_string(),
        version: "1".into(),
    };
    let inspected = server
        .inspect_workflow(Extension(caller(&node.owner)), Parameters(input))
        .await
        .unwrap()
        .0
        .0;
    assert_eq!(inspected["schema"], schema, "{inspected}");
    assert_eq!(
        inspected["files"]["files"][0]["content"], source_text,
        "{inspected}"
    );
}

// Assistant workflow tools carry their mcp:<tool> name into bucket access checks for runs,
// plans, repeats, resumes, imports and draft checks; REST helpers still succeed without a tool.
#[tokio::test]
async fn tool_policy_tools() {
    use crate::routes::execution::workflow::run_wire::WorkflowRunRequest;
    use crate::tests::distributed::write;
    use aruna_core::keyspaces::{
        AUTH_KEYSPACE, GROUP_KEYSPACE, REALM_CONFIG_KEYSPACE, WORKFLOW_KEYSPACE,
        WORKFLOW_RUN_KEYSPACE, WORKFLOW_SOURCE_KEYSPACE, WORKFLOW_VERSION_KEYSPACE,
    };
    use aruna_core::request_policy::{PolicyKind, RequestPolicy};
    use aruna_core::stream::BackendStream;
    use aruna_core::structs::execution::workflow::{
        StoredFile, StoredWorkflowLanguage, WorkflowFiles, WorkflowInspection, WorkflowRecord,
        WorkflowVersionRecord, WorkflowVisibility, version_key, workflow_key,
    };
    use aruna_core::structs::execution::workflow_run::{RunState, WorkflowRunRecord, run_key};
    use aruna_core::structs::identity::auth::Actor;
    use aruna_core::structs::identity::group::{Group, GroupAuthorizationDocument};
    use aruna_core::structs::identity::realm::{RealmConfigDocument, RealmNodeKind};
    use aruna_ops_data::s3::object::put::{PutObjectConfig, PutObjectInput, PutObjectOperation};
    use aruna_runner::driver::{drive, node_routing};
    use bytes::Bytes;
    use std::collections::BTreeMap;

    let mut node = node_state().await;
    let (node_id, realm_id) = (node.state.get_node_id(), node.state.get_realm_id());
    let mut context = (*node.state.get_ctx()).clone();
    let registry = aruna_compute::registry::ExecutorRegistry::new();
    context.compute_handle = Some(Arc::new(registry.with_workflow(Arc::new(Checks))));
    let capabilities = NodeCapabilities::user_node(realm_id).unwrap();
    let state = test_state(Arc::new(context), realm_id, node_id, capabilities).await;
    node.state = Arc::new(state);
    let server = McpServer::new(node.state.clone());
    let actor = Actor {
        node_id,
        user_id: node.owner.user_id,
        realm_id,
    };
    let mut config = RealmConfigDocument::default_for_realm(realm_id, Vec::new());
    config.ensure_node(node_id, RealmNodeKind::Server);
    config.seed_default_placement();
    config.seed_job_control(node_id, 0);
    write(
        &node.state,
        REALM_CONFIG_KEYSPACE,
        realm_id.as_bytes().to_vec(),
        config.to_bytes(&actor).unwrap(),
    )
    .await;

    // Seed a workflow and output bucket in the caller's own group.
    let workflow_id = ulid::Ulid::generate();
    let cwl = "cwlVersion: v1.2\nclass: CommandLineTool\nbaseCommand: echo\n";
    let workflow = WorkflowRecord {
        workflow_id,
        group_id: node.group_id,
        name: "hello".into(),
        description: None,
        language: StoredWorkflowLanguage::Cwl,
        visibility: WorkflowVisibility::Group,
        version_count: 1,
        edam_formats: Vec::new(),
        created_by: node.owner.user_id,
        created_at_ms: 1,
        updated_at_ms: 1,
        automation_id: None,
    };
    let version = WorkflowVersionRecord {
        workflow_id,
        version: 1,
        language: StoredWorkflowLanguage::Cwl,
        entrypoint: "hello.cwl".into(),
        files: vec!["hello.cwl".into()],
        commit: None,
        digest: "sha256:00".into(),
        created_by: node.owner.user_id,
        created_at_ms: 1,
        message: None,
        uwe_yaml: None,
        images: BTreeMap::new(),
        inspection: WorkflowInspection::default(),
    };
    let files = WorkflowFiles {
        files: vec![StoredFile {
            path: "hello.cwl".into(),
            content: cwl.as_bytes().to_vec(),
            executable: false,
        }],
    };
    write(
        &node.state,
        WORKFLOW_KEYSPACE,
        workflow_key(workflow_id).to_vec(),
        workflow.to_bytes().unwrap(),
    )
    .await;
    write(
        &node.state,
        WORKFLOW_VERSION_KEYSPACE,
        version_key(workflow_id, 1).to_vec(),
        version.to_bytes().unwrap(),
    )
    .await;
    write(
        &node.state,
        WORKFLOW_SOURCE_KEYSPACE,
        version_key(workflow_id, 1).to_vec(),
        files.to_bytes().unwrap(),
    )
    .await;
    let ctx = node.state.get_ctx();
    aruna_runner::testing::seed_bucket(
        &ctx,
        "results",
        node.group_id,
        node.owner.user_id,
        Vec::new(),
    )
    .await;

    // Seed a second group that grants viewer READ to owner while forbidding mcp: operations.
    let other_group = ulid::Ulid::from_parts(40, 40);
    let mut doc =
        GroupAuthorizationDocument::default_group_doc(node.stranger.user_id, realm_id, other_group);
    for role in doc.roles.values_mut() {
        if role.name == "viewer" {
            role.assigned_users.insert(node.owner.user_id);
        }
    }
    doc.policies = vec![RequestPolicy {
        policy_id: ulid::Ulid::from_parts(9, 9),
        name: "deny-mcp".to_string(),
        kind: PolicyKind::Deny,
        when: None,
        expression: "operation.startsWith('mcp:')".to_string(),
        enabled: true,
    }];
    let group = Group {
        display_name: "other".into(),
        group_id: other_group,
        realm_id,
        roles: doc.roles.keys().copied().collect(),
        owner: node.stranger.user_id,
    };
    write(
        &node.state,
        AUTH_KEYSPACE,
        other_group.to_bytes().to_vec(),
        doc.to_bytes(&actor).unwrap(),
    )
    .await;
    write(
        &node.state,
        GROUP_KEYSPACE,
        other_group.to_bytes().to_vec(),
        group.to_bytes(&actor).unwrap(),
    )
    .await;
    aruna_runner::testing::seed_bucket(
        &ctx,
        "shared",
        other_group,
        node.stranger.user_id,
        Vec::new(),
    )
    .await;
    let put = PutObjectOperation::new(PutObjectConfig {
        user_id: node.stranger.user_id,
        group_id: other_group,
        realm_id,
        node_id,
        request: PutObjectInput {
            bucket: "shared".into(),
            key: "flows/hello.cwl".into(),
            content_length: Some(cwl.len() as u64),
            body: Some(BackendStream::once(Bytes::from_static(cwl.as_bytes()))),
        },
        expected_checksums: Vec::new(),
        checksum_type: None,
        exists: false,
        version_source: None,
        preassigned_version_id: None,
        quota_ceiling: None,
        routing: node_routing(&ctx).snapshot(other_group),
    });
    let ver = drive(put, &ctx).await.unwrap().version_id;

    let owner = || Extension(caller(&node.owner));
    let run_json = json!({
        "group_id": node.group_id.to_string(),
        "workflow_id": workflow_id.to_string(),
        "version": "1",
        "values": {"file": "s3://shared/flows/hello.cwl"},
        "inputs": {"reads": {
            "bucket": "shared",
            "key": "flows/hello.cwl",
            "version_id": ver.to_string()
        }},
        "output": {"bucket": "results", "prefix": "hello/"}
    });
    let started = server.start_workflow_run(
        owner(),
        Parameters(BodyInput {
            body: JsonPayload(run_json.clone()),
        }),
    );
    assert_eq!(code(crate::mcp::refused(started.await)), "Forbidden");

    let planned = server.plan_workflow_run(
        owner(),
        Parameters(BodyInput {
            body: JsonPayload(run_json.clone()),
        }),
    );
    assert_eq!(code(crate::mcp::refused(planned.await)), "Forbidden");

    let created = server.create_workflow(
        owner(),
        Parameters(BodyInput {
            body: JsonPayload(json!({
                "group_id": node.group_id.to_string(),
                "name": "imported",
                "objects": {"bucket": "shared", "prefix": "flows/"}
            })),
        }),
    );
    assert_eq!(code(crate::mcp::refused(created.await)), "Forbidden");

    let published = server.publish_workflow_version(
        owner(),
        Parameters(VersionBodyInput {
            workflow_id: workflow_id.to_string(),
            body: JsonPayload(json!({"objects": {"bucket": "shared", "prefix": "flows/"}})),
        }),
    );
    assert_eq!(code(crate::mcp::refused(published.await)), "Forbidden");

    let validated = server.validate_workflow(
        owner(),
        Parameters(BodyInput {
            body: JsonPayload(json!({
                "language": "cwl",
                "objects": {"bucket": "shared", "prefix": "flows/"}
            })),
        }),
    );
    assert_eq!(code(crate::mcp::refused(validated.await)), "Forbidden");

    // REST start, repeat and resume still work without a tool, while MCP repeat/resume deny.
    let req: WorkflowRunRequest = serde_json::from_value(run_json).unwrap();
    let started = runs::start_for(&node.state, &node.owner, None, None, req, None).await;
    let (_, axum::Json(started)) = started.unwrap();
    let run_id = ulid::Ulid::from_string(&started.run_id).unwrap();
    let stored = aruna_runner::testing::read_value(
        &ctx.storage_handle,
        WORKFLOW_RUN_KEYSPACE,
        run_key(run_id).to_vec(),
    )
    .await
    .unwrap();
    let mut record = WorkflowRunRecord::from_bytes(&stored).unwrap();
    record.state = RunState::Succeeded;
    write(
        &node.state,
        WORKFLOW_RUN_KEYSPACE,
        run_key(run_id).to_vec(),
        record.to_bytes().unwrap(),
    )
    .await;

    let repeated = server.repeat_workflow_run(
        owner(),
        Parameters(RunInput {
            run_id: started.run_id.clone(),
        }),
    );
    assert_eq!(code(crate::mcp::refused(repeated.await)), "Forbidden");
    let resumed = server.resume_workflow_run(
        owner(),
        Parameters(RunInput {
            run_id: started.run_id.clone(),
        }),
    );
    assert_eq!(code(crate::mcp::refused(resumed.await)), "Forbidden");
    for how in [Follow::Repeat, Follow::Resume] {
        let followed =
            runs::follow_for(&node.state, &node.owner, None, &started.run_id, how, None).await;
        assert!(followed.is_ok(), "{how:?}: {followed:?}");
    }
}
