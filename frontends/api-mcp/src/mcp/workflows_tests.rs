//! Tests the workflow tools through the MCP server: listing, refused bodies and unknown runs.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::*;
use crate::mcp::caller;
use crate::tests::distributed::node_state;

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
