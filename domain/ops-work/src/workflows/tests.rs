//! Tests the workflow registry and tool catalog on memory storage with a scripted coordinator:
//! every source kind, group access and visibility, paging, stored results and the tools.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::sync::{Arc, Mutex};

use aruna_compute::registry::ExecutorRegistry;
use aruna_core::effects::StorageEffect;
use aruna_core::events::{Event, StorageEvent};
use aruna_core::id::NodeId;
use aruna_core::keyspaces::{AUTH_KEYSPACE, GROUP_KEYSPACE, REALM_CONFIG_KEYSPACE};
use aruna_core::structs::execution::workflow::{
    StoredFile, StoredWorkflowLanguage, ToolCuration, ToolRecord, WorkflowVisibility,
};
use aruna_core::structs::identity::auth::{Actor, AuthContext};
use aruna_core::structs::identity::group::{Group, GroupAuthorizationDocument};
use aruna_core::structs::identity::realm::{
    RealmAuthorizationDocument, RealmConfigDocument, RealmId, RealmNodeKind,
};
use aruna_core::user::id::UserId;
use aruna_core::workflow::{WorkflowAnswer, WorkflowEffect, WorkflowError, WorkflowHost};
use aruna_runner::driver::{DriverContext, drive};
use aruna_workflow_contract::preflight::{
    ComposedLowering, Diagnostic, DiagnosticPointer, GraphEdge, GraphNode, NodeKind, Severity,
    SourceFile, SuggestDirection, WorkflowGraph,
};
use aruna_workflow_contract::{ContractError, PreflightKind, PreflightResult};
use serde_json::{Value, json};
use ulid::Ulid;

use super::import::{
    AddVersionOperation, COMPOSED_ENTRY, CreateWorkflowOperation, GitInput, NewWorkflow,
    ObjectsInput, SourceInput, catalog_tools, step_places,
};
use super::inspect::{
    Draft, Facet, FacetValue, InspectOperation, ValidateDraftOperation, ValidateValuesOperation,
};
use super::reads::{
    DeleteWorkflowOperation, GetWorkflowOperation, ListWorkflowsOperation, PatchWorkflowOperation,
    WorkflowFilter, WorkflowPatch,
};
use super::tools::{
    CreateToolOperation, DeleteToolOperation, ExtractSource, ExtractToolsOperation,
    GetToolOperation, ListToolsOperation, PortQuery, SuggestToolsOperation, ToolFilter,
};
use super::versions::{GetVersionOperation, ListVersionsOperation};
use super::{CatalogError, GraphView};

const CWL: &str = "cwlVersion: v1.2\nclass: CommandLineTool\nbaseCommand: echo\n";
pub(super) const COMPOSED: &str = "uwe_version: \"1\"\nsteps:\n  first:\n    tool: reverse\n";

/// A coordinator that answers from the request alone and counts what it was asked.
#[derive(Default)]
struct Scripted {
    asked: Mutex<Vec<&'static str>>,
}

impl Scripted {
    fn count(&self, name: &str) -> usize {
        self.asked
            .lock()
            .unwrap()
            .iter()
            .filter(|asked| **asked == name)
            .count()
    }
}

fn reverse_tool(address: &str) -> Value {
    json!({
        "id": "reverse", "version": "1", "title": "Reverse",
        "source": {"kind": "argo", "address": address, "revision": "r1"},
        "inputs": [{"name": "text", "kind": "file", "formats": ["format_2330"]}],
        "outputs": [{"name": "reversed", "kind": "file", "format": {"terms": ["format_2330"]}}]
    })
}

pub(super) fn answer(kind: PreflightKind) -> Result<PreflightResult, WorkflowError> {
    let broken = |source: &aruna_workflow_contract::preflight::WorkflowSource| {
        source.files.iter().any(|file| file.content == b"broken")
    };
    Ok(match kind {
        PreflightKind::Check {
            source,
            language,
            entrypoint,
        } => {
            if broken(&source) {
                return Err(WorkflowError::Refused(ContractError::workflow(
                    "cannot parse",
                )));
            }
            let language = language.map_or("cwl".into(), |language| {
                serde_json::to_value(language)
                    .unwrap()
                    .as_str()
                    .unwrap()
                    .to_owned()
            });
            PreflightResult::Check {
                runnable: true,
                report_json: json!({"language": language, "parts": [
                    {"name": "echo", "support": "compiled", "images": ["debian:stable-slim"],
                        "location": format!("{entrypoint}:3:1")}
                ], "notes": ["remote files were not read"]}),
                images: vec!["debian:stable-slim".into()],
            }
        }
        PreflightKind::Inspect { .. } => PreflightResult::Inspect {
            form_json: json!({"schema": {"type": "object", "required": ["message"]}}),
            graph: WorkflowGraph {
                nodes: vec![GraphNode {
                    id: "echo".into(),
                    label: "echo".into(),
                    kind: NodeKind::Step,
                    tool: None,
                    version: None,
                    file: None,
                    line: None,
                }],
                edges: Vec::new(),
            },
        },
        PreflightKind::ValidateValues { values, .. } => {
            let valid = values["message"].is_string();
            let diagnostics: Vec<Value> = match valid {
                true => Vec::new(),
                false => vec![
                    json!({"message": "message is required", "instance_path": "", "input": "message", "keyword": "required"}),
                ],
            };
            PreflightResult::ValidateValues {
                valid,
                response_json: json!({"accepted": valid, "diagnostics": diagnostics}),
            }
        }
        PreflightKind::LowerComposed {
            uwe_yaml,
            catalog_tools,
            tool_files,
        } => {
            let known = catalog_tools.iter().any(|tool| tool["id"] == "reverse")
                && tool_files.file("reverse/1/tools/reverse.yaml").is_some();
            let mut lowering = ComposedLowering {
                graph: WorkflowGraph {
                    nodes: vec![GraphNode {
                        id: "first".into(),
                        label: "first".into(),
                        kind: NodeKind::Step,
                        tool: Some("reverse".into()),
                        version: Some("1".into()),
                        file: None,
                        line: None,
                    }],
                    edges: vec![GraphEdge {
                        from: "input:text".into(),
                        to: "first".into(),
                        from_port: Some("text".into()),
                        to_port: Some("text".into()),
                    }],
                },
                ..ComposedLowering::default()
            };
            match known && uwe_yaml.contains("tool: reverse") {
                true => lowering.wir_json = Some(json!({"wir_version": "1"})),
                false => lowering.diagnostics.push(Diagnostic {
                    severity: Severity::Error,
                    message: "step first: no tool reverse".into(),
                    pointer: DiagnosticPointer {
                        node: Some("first".into()),
                        ..DiagnosticPointer::default()
                    },
                }),
            }
            PreflightResult::LowerComposed(lowering)
        }
        PreflightKind::ExtractTools { entrypoint, .. } => PreflightResult::ExtractTools {
            tools: vec![reverse_tool(&match entrypoint.as_str() {
                "packed.cwl" => format!("{entrypoint}#reverse"),
                _ => entrypoint,
            })],
        },
        PreflightKind::SuggestTools {
            catalog_tools,
            direction,
            ..
        } => {
            let port = match direction {
                SuggestDirection::Followers => "text",
                SuggestDirection::Producers => "reversed",
            };
            let suggestions = (catalog_tools.iter())
                .map(|tool| {
                    json!({"tool": tool["id"], "version": tool["version"], "port": port,
                    "check": {"fit": "fits", "scatter": false, "format": "exact", "findings": []}})
                })
                .collect();
            PreflightResult::SuggestTools { suggestions }
        }
        other => {
            return Err(WorkflowError::Refused(ContractError::unsupported(
                other.name(),
            )));
        }
    })
}

#[async_trait::async_trait]
impl WorkflowHost for Scripted {
    async fn serve(&self, effect: WorkflowEffect) -> WorkflowAnswer {
        let WorkflowEffect::Preflight(kind) = effect else {
            return WorkflowAnswer::Opened(Err(WorkflowError::Unavailable));
        };
        self.asked.lock().unwrap().push(kind.name());
        WorkflowAnswer::Preflight(answer(kind))
    }
}

pub(super) struct Fixture {
    pub(super) context: DriverContext,
    host: Arc<Scripted>,
    pub(super) node: NodeId,
    pub(super) alice: AuthContext,
    pub(super) bob: AuthContext,
    pub(super) stranger: AuthContext,
    pub(super) group_a: Ulid,
    pub(super) group_b: Ulid,
}

pub(super) async fn write(
    context: &DriverContext,
    space: &'static str,
    key: Vec<u8>,
    value: Vec<u8>,
) {
    let effect = StorageEffect::Write {
        key_space: space,
        key: key.into(),
        value: value.into(),
        txn_id: None,
    };
    let event = context.storage_handle.send_storage_effect(effect).await;
    assert!(
        matches!(event, Event::Storage(StorageEvent::WriteResult { .. })),
        "{event:?}"
    );
}

pub(super) async fn fixture() -> Fixture {
    let context =
        aruna_runner::testing::test_context(aruna_storage::storage::memory::MemoryStorage::open());
    let fixture = fixture_over(context);
    fixture.seed().await;
    fixture
}

/// The fixture's users and groups over `context`, which [`Fixture::seed`] stores.
pub(super) fn fixture_over(mut context: DriverContext) -> Fixture {
    let host = Arc::new(Scripted::default());
    let registry = ExecutorRegistry::new().with_workflow(host.clone());
    context.compute_handle = Some(Arc::new(registry));
    let realm_id = RealmId([5u8; 32]);
    let node = aruna_ops_identity::testing::node(3);
    let user = |seed: u8| {
        AuthContext::new(
            UserId::new(Ulid::from_bytes([seed; 16]), realm_id),
            realm_id,
        )
    };
    let (alice, bob, stranger) = (user(1), user(2), user(9));
    let (group_a, group_b) = (Ulid::from_bytes([10; 16]), Ulid::from_bytes([11; 16]));
    Fixture {
        context,
        host,
        node,
        alice,
        bob,
        stranger,
        group_a,
        group_b,
    }
}

pub(super) fn upload(content: &str) -> SourceInput {
    SourceInput::Upload {
        files: vec![SourceFile {
            path: "hello.cwl".into(),
            content: content.as_bytes().to_vec(),
            executable: false,
        }],
        entrypoint: "hello.cwl".into(),
    }
}

pub(super) fn new_workflow(group_id: Ulid, name: &str, source: SourceInput) -> NewWorkflow {
    NewWorkflow {
        group_id,
        name: name.into(),
        description: Some("Says hello".into()),
        language: None,
        visibility: WorkflowVisibility::Group,
        source,
    }
}

impl Fixture {
    pub(super) async fn seed(&self) {
        let (context, realm_id) = (&self.context, self.alice.realm_id);
        let actor = Actor {
            node_id: self.node,
            user_id: self.alice.user_id,
            realm_id,
        };
        let realm_auth = RealmAuthorizationDocument::default_realm_doc(realm_id);
        write(
            context,
            AUTH_KEYSPACE,
            realm_id.as_bytes().to_vec(),
            realm_auth.to_bytes(&actor).unwrap(),
        )
        .await;
        let mut config = RealmConfigDocument::default_for_realm(realm_id, Vec::new());
        config.ensure_node(self.node, RealmNodeKind::Server);
        write(
            context,
            REALM_CONFIG_KEYSPACE,
            realm_id.as_bytes().to_vec(),
            config.to_bytes(&actor).unwrap(),
        )
        .await;
        for (group_id, owner) in [(self.group_a, &self.alice), (self.group_b, &self.bob)] {
            let roles =
                GroupAuthorizationDocument::default_group_doc(owner.user_id, realm_id, group_id);
            let group = Group {
                display_name: "workflows".into(),
                group_id,
                realm_id,
                roles: roles.roles.keys().copied().collect(),
                owner: owner.user_id,
            };
            write(
                context,
                AUTH_KEYSPACE,
                group_id.to_bytes().to_vec(),
                roles.to_bytes(&actor).unwrap(),
            )
            .await;
            write(
                context,
                GROUP_KEYSPACE,
                group_id.to_bytes().to_vec(),
                group.to_bytes(&actor).unwrap(),
            )
            .await;
        }
    }

    pub(super) async fn create(
        &self,
        auth: &AuthContext,
        input: NewWorkflow,
    ) -> Result<super::import::Created, CatalogError> {
        drive(
            CreateWorkflowOperation::new(auth, self.node, input),
            &self.context,
        )
        .await
    }

    async fn list(&self, auth: &AuthContext, filter: WorkflowFilter) -> Vec<String> {
        let page = drive(
            ListWorkflowsOperation::new(auth, filter, None, 50),
            &self.context,
        )
        .await
        .unwrap();
        page.items
            .into_iter()
            .map(|item| item.record.name)
            .collect()
    }

    pub(super) async fn tool(
        &self,
        auth: &AuthContext,
        group_id: Ulid,
    ) -> Result<super::tools::ToolView, CatalogError> {
        let tools = drive(
            ExtractToolsOperation::new(
                auth,
                group_id,
                ExtractSource::Files {
                    files: vec![SourceFile {
                        path: "tools/reverse.yaml".into(),
                        content: b"kind: WorkflowTemplate".to_vec(),
                        executable: false,
                    }],
                    entrypoint: "tools/reverse.yaml".into(),
                    language: StoredWorkflowLanguage::Argo,
                },
                true,
            ),
            &self.context,
        )
        .await?;
        Ok(tools.tools.into_iter().next().unwrap())
    }
}

// uwe names the file of a step from the folder of the entry file, for some languages with its line
// and column; a place that is no file of the workflow is left out.
#[test]
fn step_places_known() {
    let report = json!({"parts": [
        {"name": "align", "location": "align.nf"},
        {"name": "hello", "location": "main.yaml:12:5"},
        {"name": "remote", "location": "https://example.org/x.cwl"},
        {"name": "inline"}
    ]});
    let files = ["flows/align.nf", "flows/main.yaml"];
    let places = step_places(&report, &files, "flows/main.yaml");
    let expected = [
        ("align", "flows/align.nf", None),
        ("hello", "flows/main.yaml", Some(12)),
    ];
    let expected = expected.map(|(step, file, line)| (step.to_owned(), (file.to_owned(), line)));
    assert_eq!(places, expected.into());
}

#[tokio::test]
async fn imports_uploads() {
    let fixture = fixture().await;
    let created = fixture
        .create(
            &fixture.alice,
            new_workflow(fixture.group_a, "hello", upload(CWL)),
        )
        .await
        .unwrap();
    assert_eq!(created.version, 1);
    assert!(created.digest.starts_with("sha256:"));
    let read = drive(
        GetWorkflowOperation::new(&fixture.alice, created.workflow_id),
        &fixture.context,
    )
    .await
    .unwrap();
    assert!(read.can_write);
    assert_eq!(read.record.language, StoredWorkflowLanguage::Cwl);
    let version = drive(
        GetVersionOperation::new(&fixture.alice, created.workflow_id, 1),
        &fixture.context,
    )
    .await
    .unwrap();
    assert_eq!(version.version.entrypoint, "hello.cwl");
    assert_eq!(version.version.files, ["hello.cwl"]);
    assert!(version.version.inspection.check.is_some());
    assert!(version.version.inspection.schema.is_some());
    let graph = version.version.inspection.graph.as_deref().unwrap();
    let graph: GraphView = super::from_text(graph).unwrap();
    let step = &graph.graph.nodes[0];
    assert_eq!(
        (step.file.as_deref(), step.line),
        (Some("hello.cwl"), Some(3))
    );
    // The node has no backend, so the image stays unpinned and the check says so.
    assert!(version.version.images.is_empty());
    let check = drive(
        InspectOperation::new(&fixture.alice, created.workflow_id, 1, Facet::Check),
        &fixture.context,
    )
    .await
    .unwrap();
    let FacetValue::Check(report) = check else {
        panic!("{check:?}")
    };
    assert!(report.ok);
    assert!(
        report
            .diagnostics
            .iter()
            .any(|found| found.message.contains("unpinned"))
    );

    let broken = fixture
        .create(
            &fixture.alice,
            new_workflow(fixture.group_a, "broken", upload("broken")),
        )
        .await;
    assert_eq!(broken, Err(CatalogError::Invalid("cannot parse".into())));
    let escaping = SourceInput::Upload {
        files: vec![SourceFile {
            path: "../x".into(),
            content: Vec::new(),
            executable: false,
        }],
        entrypoint: "../x".into(),
    };
    let refused = fixture
        .create(&fixture.alice, new_workflow(fixture.group_a, "x", escaping))
        .await;
    assert!(
        matches!(refused, Err(CatalogError::Invalid(_))),
        "{refused:?}"
    );
}

#[tokio::test]
async fn guards_group_access() {
    let fixture = fixture().await;
    let foreign = fixture
        .create(
            &fixture.bob,
            new_workflow(fixture.group_a, "hello", upload(CWL)),
        )
        .await;
    assert_eq!(foreign, Err(CatalogError::Forbidden));
    let created = fixture
        .create(
            &fixture.alice,
            new_workflow(fixture.group_a, "hello", upload(CWL)),
        )
        .await
        .unwrap();
    fixture
        .create(
            &fixture.bob,
            new_workflow(fixture.group_b, "other", upload(CWL)),
        )
        .await
        .unwrap();
    let id = created.workflow_id;
    let hidden = drive(
        GetWorkflowOperation::new(&fixture.bob, id),
        &fixture.context,
    )
    .await;
    assert_eq!(hidden, Err(CatalogError::NotFound));
    assert_eq!(
        fixture.list(&fixture.bob, WorkflowFilter::default()).await,
        ["other"]
    );
    assert!(
        fixture
            .list(&fixture.stranger, WorkflowFilter::default())
            .await
            .is_empty()
    );

    let public = WorkflowPatch {
        visibility: Some(WorkflowVisibility::Public),
        name: Some("hello public".into()),
        ..WorkflowPatch::default()
    };
    let patched = drive(
        PatchWorkflowOperation::new(&fixture.alice, id, public),
        &fixture.context,
    )
    .await
    .unwrap();
    assert_eq!(patched.record.name, "hello public");
    let shared = drive(
        GetWorkflowOperation::new(&fixture.bob, id),
        &fixture.context,
    )
    .await
    .unwrap();
    assert!(!shared.can_write);
    let mut listed = fixture.list(&fixture.bob, WorkflowFilter::default()).await;
    listed.sort();
    assert_eq!(listed, ["hello public", "other"]);
    assert_eq!(
        fixture
            .list(&fixture.stranger, WorkflowFilter::default())
            .await,
        ["hello public"]
    );
    let group_only = WorkflowFilter {
        group_id: Some(fixture.group_b),
        ..WorkflowFilter::default()
    };
    assert_eq!(fixture.list(&fixture.bob, group_only).await, ["other"]);

    let renamed = WorkflowPatch {
        name: Some("taken".into()),
        ..WorkflowPatch::default()
    };
    let refused = drive(
        PatchWorkflowOperation::new(&fixture.bob, id, renamed),
        &fixture.context,
    )
    .await;
    assert_eq!(refused, Err(CatalogError::Forbidden));
    let removed = drive(
        DeleteWorkflowOperation::new((&fixture.bob, fixture.node), id),
        &fixture.context,
    )
    .await;
    assert_eq!(removed, Err(CatalogError::Forbidden));
    let added = drive(
        AddVersionOperation::new((&fixture.bob, fixture.node), id, upload(CWL), None),
        &fixture.context,
    )
    .await;
    assert_eq!(added, Err(CatalogError::Forbidden));

    drive(
        DeleteWorkflowOperation::new((&fixture.alice, fixture.node), id),
        &fixture.context,
    )
    .await
    .unwrap();
    let gone = drive(
        GetVersionOperation::new(&fixture.alice, id, 1),
        &fixture.context,
    )
    .await;
    assert_eq!(gone, Err(CatalogError::NotFound));
    assert_eq!(
        drive(
            DeleteWorkflowOperation::new((&fixture.alice, fixture.node), id),
            &fixture.context
        )
        .await,
        Err(CatalogError::NotFound)
    );
}

#[tokio::test]
async fn pages_versions() {
    let fixture = fixture().await;
    let created = fixture
        .create(
            &fixture.alice,
            new_workflow(fixture.group_a, "hello", upload(CWL)),
        )
        .await
        .unwrap();
    let id = created.workflow_id;
    for message in ["second", "third"] {
        let added = AddVersionOperation::new(
            (&fixture.alice, fixture.node),
            id,
            upload(CWL),
            Some(message.into()),
        );
        drive(added, &fixture.context).await.unwrap();
    }
    let wir = AddVersionOperation::new(
        (&fixture.alice, fixture.node),
        id,
        SourceInput::Wir(json!({"wir_version": "1"})),
        None,
    );
    assert!(matches!(
        drive(wir, &fixture.context).await,
        Err(CatalogError::Invalid(_))
    ));
    let first = drive(
        ListVersionsOperation::new(&fixture.alice, id, None, 2),
        &fixture.context,
    )
    .await
    .unwrap();
    let numbers: Vec<u32> = first.items.iter().map(|version| version.version).collect();
    assert_eq!((numbers, first.next, first.total), (vec![1, 2], Some(2), 3));
    let rest = drive(
        ListVersionsOperation::new(&fixture.alice, id, first.next, 2),
        &fixture.context,
    )
    .await
    .unwrap();
    assert_eq!(rest.items[0].message.as_deref(), Some("third"));
    assert_eq!(rest.next, None);
    let read = drive(
        GetWorkflowOperation::new(&fixture.alice, id),
        &fixture.context,
    )
    .await
    .unwrap();
    assert_eq!(read.record.version_count, 3);

    let wir_workflow = new_workflow(
        fixture.group_a,
        "lowered",
        SourceInput::Wir(json!({"wir_version": "1"})),
    );
    let wir = fixture.create(&fixture.alice, wir_workflow).await.unwrap();
    let wir_version = drive(
        GetVersionOperation::new(&fixture.alice, wir.workflow_id, 1),
        &fixture.context,
    )
    .await
    .unwrap();
    assert_eq!(wir_version.version.entrypoint, "workflow.wir.json");
    assert_eq!(wir_version.workflow.language, StoredWorkflowLanguage::Wir);
    let only_wir = WorkflowFilter {
        language: Some(StoredWorkflowLanguage::Wir),
        ..WorkflowFilter::default()
    };
    assert_eq!(fixture.list(&fixture.alice, only_wir).await, ["lowered"]);
    let words = WorkflowFilter {
        text: Some("SAYS".into()),
        ..WorkflowFilter::default()
    };
    assert_eq!(fixture.list(&fixture.alice, words).await.len(), 2);
    let page = drive(
        ListWorkflowsOperation::new(&fixture.alice, WorkflowFilter::default(), None, 1),
        &fixture.context,
    )
    .await
    .unwrap();
    assert_eq!((page.items.len(), page.total), (1, 2));
    let next = drive(
        ListWorkflowsOperation::new(&fixture.alice, WorkflowFilter::default(), page.next, 1),
        &fixture.context,
    )
    .await
    .unwrap();
    assert_eq!((next.items.len(), next.next), (1, None));
}

#[tokio::test]
async fn lowers_composed_workflows() {
    let fixture = fixture().await;
    let missing = fixture
        .create(
            &fixture.alice,
            new_workflow(
                fixture.group_a,
                "draft",
                SourceInput::UweYaml(COMPOSED.into()),
            ),
        )
        .await
        .unwrap();
    let check = drive(
        InspectOperation::new(&fixture.alice, missing.workflow_id, 1, Facet::Check),
        &fixture.context,
    )
    .await
    .unwrap();
    assert!(matches!(check, FacetValue::Check(report) if !report.ok));

    let tool = fixture.tool(&fixture.alice, fixture.group_a).await.unwrap();
    assert_eq!(
        tool.definition["source"]["address"],
        "reverse/1/tools/reverse.yaml"
    );
    let composed = fixture
        .create(
            &fixture.alice,
            new_workflow(
                fixture.group_a,
                "twice",
                SourceInput::UweYaml(COMPOSED.into()),
            ),
        )
        .await
        .unwrap();
    let version = drive(
        GetVersionOperation::new(&fixture.alice, composed.workflow_id, 1),
        &fixture.context,
    )
    .await
    .unwrap();
    assert_eq!(version.workflow.language, StoredWorkflowLanguage::Uwe);
    assert_eq!(version.version.uwe_yaml.as_deref(), Some(COMPOSED));
    assert_eq!(
        version.version.files,
        ["workflow.uwe.yaml", "workflow.wir.json"]
    );
    let graph = drive(
        InspectOperation::new(&fixture.alice, composed.workflow_id, 1, Facet::Graph),
        &fixture.context,
    )
    .await
    .unwrap();
    let FacetValue::Graph(graph) = graph else {
        panic!("{graph:?}")
    };
    assert!(graph.complete);
    let step = &graph.graph.nodes[0];
    assert_eq!(step.tool.as_deref(), Some("reverse"));
    assert_eq!(
        (step.file.as_deref(), step.line),
        (Some(COMPOSED_ENTRY), None)
    );
    let upload = AddVersionOperation::new(
        (&fixture.alice, fixture.node),
        composed.workflow_id,
        upload(CWL),
        None,
    );
    assert!(matches!(
        drive(upload, &fixture.context).await,
        Err(CatalogError::Invalid(_))
    ));
}

#[tokio::test]
async fn stores_inspection_once() {
    let fixture = fixture().await;
    let created = fixture
        .create(
            &fixture.alice,
            new_workflow(fixture.group_a, "hello", upload(CWL)),
        )
        .await
        .unwrap();
    let id = created.workflow_id;
    let inspected = fixture.host.count("inspect");
    let schema = drive(
        InspectOperation::new(&fixture.alice, id, 1, Facet::Schema),
        &fixture.context,
    )
    .await
    .unwrap();
    assert_eq!(
        schema,
        FacetValue::Schema(json!({"type": "object", "required": ["message"]}))
    );
    assert_eq!(fixture.host.count("inspect"), inspected);
    for _ in 0..2 {
        let tools = drive(
            InspectOperation::new(&fixture.alice, id, 1, Facet::Tools),
            &fixture.context,
        )
        .await
        .unwrap();
        assert!(matches!(tools, FacetValue::Tools(found) if found.len() == 1));
    }
    assert_eq!(fixture.host.count("extract_tools"), 1);
    let hidden = drive(
        InspectOperation::new(&fixture.bob, id, 1, Facet::Tools),
        &fixture.context,
    )
    .await;
    assert_eq!(hidden, Err(CatalogError::NotFound));

    let values = |values: Value| ValidateValuesOperation::new(&fixture.alice, id, 1, values);
    let ok = drive(values(json!({"message": "hi"})), &fixture.context)
        .await
        .unwrap();
    assert!(ok.ok && ok.diagnostics.is_empty());
    let refused = drive(values(json!({})), &fixture.context).await.unwrap();
    assert!(!refused.ok);
    assert_eq!(refused.diagnostics[0]["input"], "message");
}

#[tokio::test]
async fn validates_drafts() {
    let fixture = fixture().await;
    fixture.tool(&fixture.alice, fixture.group_a).await.unwrap();
    let composed = Draft {
        language: StoredWorkflowLanguage::Uwe,
        group_id: Some(fixture.group_a),
        uwe_yaml: Some(COMPOSED.into()),
        files: Vec::new(),
        entrypoint: None,
        git: None,
        objects: None,
    };
    let report = drive(
        ValidateDraftOperation::new(&fixture.alice, composed.clone()),
        &fixture.context,
    )
    .await
    .unwrap();
    assert!(report.check.ok);
    assert_eq!(report.wir, Some(json!({"wir_version": "1"})));
    let foreign = drive(
        ValidateDraftOperation::new(&fixture.bob, composed),
        &fixture.context,
    )
    .await;
    assert_eq!(foreign, Err(CatalogError::Forbidden));
    let files = Draft {
        language: StoredWorkflowLanguage::Cwl,
        group_id: None,
        uwe_yaml: None,
        files: vec![SourceFile {
            path: "hello.cwl".into(),
            content: b"broken".to_vec(),
            executable: false,
        }],
        entrypoint: Some("hello.cwl".into()),
        git: None,
        objects: None,
    };
    let report = drive(
        ValidateDraftOperation::new(&fixture.alice, files),
        &fixture.context,
    )
    .await
    .unwrap();
    assert!(!report.check.ok);
    assert_eq!(report.check.diagnostics[0].message, "cannot parse");
    assert!(
        fixture
            .list(&fixture.alice, WorkflowFilter::default())
            .await
            .is_empty()
    );
}

#[tokio::test]
async fn manages_catalog_tools() {
    let fixture = fixture().await;
    let created = drive(
        CreateToolOperation::new(&fixture.alice, fixture.group_a, reverse_tool("main.nf")),
        &fixture.context,
    )
    .await
    .unwrap();
    assert_eq!(created.record.curation, ToolCuration::Unchecked);
    let again = drive(
        CreateToolOperation::new(&fixture.alice, fixture.group_a, reverse_tool("main.nf")),
        &fixture.context,
    )
    .await;
    assert!(matches!(again, Err(CatalogError::Conflict(_))));
    let foreign = drive(
        CreateToolOperation::new(&fixture.bob, fixture.group_a, reverse_tool("main.nf")),
        &fixture.context,
    )
    .await;
    assert_eq!(foreign, Err(CatalogError::Forbidden));
    let unnamed = drive(
        CreateToolOperation::new(&fixture.alice, fixture.group_a, json!({"id": "x"})),
        &fixture.context,
    )
    .await;
    assert!(matches!(unnamed, Err(CatalogError::Invalid(_))));
    // Another group may hold its own copy of the same tool version.
    drive(
        CreateToolOperation::new(&fixture.bob, fixture.group_b, reverse_tool("main.nf")),
        &fixture.context,
    )
    .await
    .unwrap();

    let list =
        |auth: &AuthContext, filter: ToolFilter| ListToolsOperation::new(auth, filter, None, 10);
    let all = drive(
        list(&fixture.alice, ToolFilter::default()),
        &fixture.context,
    )
    .await
    .unwrap();
    assert_eq!(all.total, 1);
    let argo = ToolFilter {
        language: Some("argo".into()),
        format: Some("format_2330".into()),
        ..ToolFilter::default()
    };
    assert_eq!(
        drive(list(&fixture.alice, argo), &fixture.context)
            .await
            .unwrap()
            .total,
        1
    );
    let curated = ToolFilter {
        curation: Some(ToolCuration::Curated),
        ..ToolFilter::default()
    };
    assert_eq!(
        drive(list(&fixture.alice, curated), &fixture.context)
            .await
            .unwrap()
            .total,
        0
    );
    let read = drive(
        GetToolOperation::new(&fixture.stranger, "reverse", "1"),
        &fixture.context,
    )
    .await;
    assert_eq!(read, Err(CatalogError::NotFound));
    let read = drive(
        GetToolOperation::new(&fixture.bob, "reverse", "1"),
        &fixture.context,
    )
    .await
    .unwrap();
    assert_eq!(read.record.group_id, fixture.group_b);

    let suggest = |direction| PortQuery {
        direction,
        kind: json!("file"),
        cardinality: json!("one"),
        formats: Vec::new(),
        conditions: Vec::new(),
        limit: 5,
    };
    let next = drive(
        SuggestToolsOperation::new(
            &fixture.alice,
            Some(fixture.group_a),
            suggest(SuggestDirection::Followers),
        ),
        &fixture.context,
    )
    .await
    .unwrap();
    assert_eq!(
        (
            next[0].tool.record.tool_id.as_str(),
            next[0].port.as_str(),
            next[0].fit.as_str()
        ),
        ("reverse", "text", "fits")
    );
    let previous = drive(
        SuggestToolsOperation::new(&fixture.alice, None, suggest(SuggestDirection::Producers)),
        &fixture.context,
    )
    .await
    .unwrap();
    assert_eq!(previous[0].port, "reversed");
    let foreign = drive(
        SuggestToolsOperation::new(
            &fixture.bob,
            Some(fixture.group_a),
            suggest(SuggestDirection::Followers),
        ),
        &fixture.context,
    )
    .await;
    assert_eq!(foreign, Err(CatalogError::Forbidden));

    drive(
        DeleteToolOperation::new(&fixture.alice, "reverse", "1"),
        &fixture.context,
    )
    .await
    .unwrap();
    let gone = drive(
        DeleteToolOperation::new(&fixture.alice, "reverse", "1"),
        &fixture.context,
    )
    .await;
    assert_eq!(gone, Err(CatalogError::NotFound));
    assert!(
        drive(
            GetToolOperation::new(&fixture.bob, "reverse", "1"),
            &fixture.context
        )
        .await
        .is_ok()
    );
}

// A tool of a packed CWL document keeps the file, and its own name behind it.
#[tokio::test]
async fn packed_tools_kept() {
    let fixture = fixture().await;
    let source = ExtractSource::Files {
        files: vec![SourceFile {
            path: "packed.cwl".into(),
            content: b"$graph: []".to_vec(),
            executable: false,
        }],
        entrypoint: "packed.cwl".into(),
        language: StoredWorkflowLanguage::Cwl,
    };
    let extract = ExtractToolsOperation::new(&fixture.alice, fixture.group_a, source, false);
    let shown = drive(extract, &fixture.context).await.unwrap();
    let tool = &shown.tools[0];
    let address = &tool.definition["source"]["address"];
    assert_eq!(address, "reverse/1/packed.cwl#reverse");
    assert_eq!(tool.record.files[0].path, "reverse/1/packed.cwl");
}

// A tool keeps the files it runs with: what its file names, what those name, and the config beside
// a Nextflow script. Other files of the source stay out.
#[tokio::test]
async fn tool_companions_kept() {
    let fixture = fixture().await;
    let file = |path: &str, content: &str| SourceFile {
        path: path.into(),
        content: content.as_bytes().to_vec(),
        executable: false,
    };
    let files = vec![
        file(
            "rules/Snakefile",
            "rule plot:\n    script: \"../scripts/plot.py\"",
        ),
        file("rules/main.nf", "include { twice } from './lib'"),
        file(
            "rules/lib.nf",
            "include { by } from './times'\ndef twice(x) { by(x, 2) }",
        ),
        file("rules/times/main.nf", "def by(x, y) { x * y }"),
        file("rules/nextflow.config", "process.container = 'debian'"),
        file("scripts/plot.py", "from colors import red"),
        file("scripts/colors.py", "red = 1"),
        file("README.md", "Plots."),
    ];
    let snakemake = ["rules/Snakefile", "scripts/plot.py", "scripts/colors.py"];
    let nextflow = [
        "rules/main.nf",
        "rules/nextflow.config",
        "rules/lib.nf",
        "rules/times/main.nf",
    ];
    for (language, kept) in [
        (StoredWorkflowLanguage::Snakemake, &snakemake[..]),
        (StoredWorkflowLanguage::Nextflow, &nextflow[..]),
    ] {
        let source = ExtractSource::Files {
            files: files.clone(),
            entrypoint: kept[0].into(),
            language,
        };
        let extract = ExtractToolsOperation::new(&fixture.alice, fixture.group_a, source, false);
        let shown = drive(extract, &fixture.context).await.unwrap();
        let stored = shown.tools[0].record.files.iter();
        let stored: Vec<_> = stored.map(|file| file.path.as_str()).collect();
        let expected: Vec<_> = kept
            .iter()
            .map(|path| format!("reverse/1/{path}"))
            .collect();
        assert_eq!(stored, expected);
    }
}

// A request to lower a workflow holds the files of the tools it names only, each in the versions
// that the workflow may use, however many tools the group has.
#[tokio::test]
async fn unused_files_omitted() {
    let fixture = fixture().await;
    let tool = fixture.tool(&fixture.alice, fixture.group_a).await.unwrap();
    let version = |version: &str| ToolRecord {
        version: version.into(),
        files: vec![StoredFile {
            path: format!("reverse/{version}/reverse.yaml"),
            ..tool.record.files[0].clone()
        }],
        ..tool.record.clone()
    };
    // The newest one has no files and may be broken, so uwe can fall back to the one before.
    let newest = ToolRecord {
        files: Vec::new(),
        ..version("1.0")
    };
    let tools = [version("0.7"), version("0.8"), version("0.9"), newest];
    for (text, expected) in [
        ("tool: reverse", &["0.9"][..]),
        ("tool: reverse\n    version: \"0.7\"", &["0.7", "0.9"]),
        ("tool: shout", &[]),
    ] {
        let (definitions, sent) = catalog_tools(&tools, text).unwrap();
        assert_eq!(definitions.len(), 4);
        let sent: Vec<_> = sent.files.iter().map(|file| file.path.as_str()).collect();
        let expected = expected
            .iter()
            .map(|version| format!("reverse/{version}/reverse.yaml"));
        assert_eq!(sent, expected.collect::<Vec<_>>(), "{text}");
    }
}

#[tokio::test]
async fn extracts_tools() {
    let fixture = fixture().await;
    let created = fixture
        .create(
            &fixture.alice,
            new_workflow(fixture.group_a, "hello", upload(CWL)),
        )
        .await
        .unwrap();
    let source = ExtractSource::Workflow {
        workflow_id: created.workflow_id,
        version: 1,
    };
    let shown = drive(
        ExtractToolsOperation::new(&fixture.alice, fixture.group_a, source.clone(), false),
        &fixture.context,
    )
    .await
    .unwrap();
    assert_eq!(shown.tools.len(), 1);
    assert_eq!(shown.tools[0].record.files[0].path, "reverse/1/hello.cwl");
    let listed = drive(
        ListToolsOperation::new(&fixture.alice, ToolFilter::default(), None, 10),
        &fixture.context,
    )
    .await
    .unwrap();
    assert_eq!(listed.total, 0);
    let foreign = drive(
        ExtractToolsOperation::new(&fixture.bob, fixture.group_b, source.clone(), true),
        &fixture.context,
    )
    .await;
    assert_eq!(foreign, Err(CatalogError::NotFound));
    let viewer = drive(
        ExtractToolsOperation::new(&fixture.bob, fixture.group_a, source.clone(), false),
        &fixture.context,
    )
    .await;
    assert_eq!(viewer, Err(CatalogError::Forbidden));
    drive(
        ExtractToolsOperation::new(&fixture.alice, fixture.group_a, source, true),
        &fixture.context,
    )
    .await
    .unwrap();
    let listed = drive(
        ListToolsOperation::new(&fixture.alice, ToolFilter::default(), None, 10),
        &fixture.context,
    )
    .await
    .unwrap();
    assert_eq!(listed.total, 1);
    let git = ExtractSource::Git {
        git: GitInput {
            url: "https://example.org/flows.git".into(),
            revision: Some("main".into()),
            path: None,
            entrypoint: Some("main.nf".into()),
        },
        language: None,
    };
    let unavailable = drive(
        ExtractToolsOperation::new(&fixture.alice, fixture.group_a, git, false),
        &fixture.context,
    )
    .await;
    assert!(matches!(unavailable, Err(CatalogError::Unavailable(_))));
}

#[tokio::test]
async fn refuses_foreign_sources() {
    let fixture = fixture().await;
    let git = |url: &str| {
        SourceInput::Git(GitInput {
            url: url.into(),
            revision: Some("v1.0".into()),
            path: None,
            entrypoint: Some("main.nf".into()),
        })
    };
    let insecure = fixture
        .create(
            &fixture.alice,
            new_workflow(fixture.group_a, "git", git("http://example.org/x.git")),
        )
        .await;
    assert!(
        matches!(insecure, Err(CatalogError::Invalid(_))),
        "{insecure:?}"
    );
    let unavailable = fixture
        .create(
            &fixture.alice,
            new_workflow(fixture.group_a, "git", git("https://example.org/x.git")),
        )
        .await;
    assert!(
        matches!(unavailable, Err(CatalogError::Unavailable(_))),
        "{unavailable:?}"
    );
    let objects = |node_id| {
        SourceInput::Objects(ObjectsInput {
            bucket: "flows".into(),
            prefix: Some("hello/".into()),
            keys: Vec::new(),
            node_id,
            entrypoint: Some("main.nf".into()),
        })
    };
    let elsewhere = objects(Some(aruna_ops_identity::testing::node(8)));
    let refused = fixture
        .create(
            &fixture.alice,
            new_workflow(fixture.group_a, "objects", elsewhere),
        )
        .await;
    assert!(
        matches!(refused, Err(CatalogError::Invalid(_))),
        "{refused:?}"
    );
    let missing = fixture
        .create(
            &fixture.alice,
            new_workflow(fixture.group_a, "objects", objects(None)),
        )
        .await;
    assert_eq!(missing, Err(CatalogError::NotFound));
}

#[test]
fn prepares_git_source() {
    use super::import::{PrepareVersionOperation, check_git};
    use aruna_core::calls::{IoCall, IoResult, Next};
    use aruna_core::compute::effect::ComputeAnswer;
    use aruna_core::effects::Effect;
    use aruna_core::operation::Operation;
    use aruna_core::outbound::{
        GitFetchError, GitFetchResult, GitFetchedFile, OutboundEffect, OutboundEvent,
    };

    let auth = AuthContext::new(
        UserId::local(Ulid::from_parts(1, 2), RealmId::from_bytes([1u8; 32])),
        RealmId::from_bytes([1u8; 32]),
    );
    let node_id = aruna_ops_identity::testing::node(2);
    let group_id = Ulid::from_parts(1, 9);
    let git = GitInput {
        url: "https://example.org/flows.git".into(),
        revision: Some("v1.0".into()),
        path: Some("pipelines".into()),
        entrypoint: None,
    };
    let mut prepare = PrepareVersionOperation::new(
        (&auth, node_id),
        group_id,
        None,
        SourceInput::Git(git.clone()),
    );
    let Next::Call(IoCall::Effect(effect)) = prepare.first().unwrap() else {
        panic!("expected outbound git fetch effect");
    };
    let Effect::Outbound(OutboundEffect::GitFetch(request)) = *effect else {
        panic!("expected GitFetch effect");
    };
    assert_eq!(request.url, "https://example.org/flows.git");
    assert_eq!(request.revision.as_deref(), Some("v1.0"));
    assert_eq!(request.path.as_deref(), Some("pipelines"));

    let commit = "11".repeat(20);
    let fetched = GitFetchResult {
        commit: commit.clone(),
        files: vec![
            GitFetchedFile {
                path: "lib/helper.nf".into(),
                content: b"def hi() {}\n".to_vec(),
                executable: false,
            },
            GitFetchedFile {
                path: "main.nf".into(),
                content: b"workflow {}\n".to_vec(),
                executable: false,
            },
        ],
    };
    let event = Event::Outbound(OutboundEvent::GitFetched {
        result: Ok(fetched),
    });
    let Next::Call(IoCall::Effect(effect)) =
        prepare.next(IoResult::Event(Box::new(event))).unwrap()
    else {
        panic!("expected preflight check");
    };
    let Effect::Workflow(workflow) = *effect else {
        panic!("expected workflow preflight");
    };
    let WorkflowEffect::Preflight(PreflightKind::Check { entrypoint, .. }) = *workflow else {
        panic!("expected PreflightKind::Check");
    };
    assert_eq!(entrypoint, "main.nf");

    let checked = Event::Workflow(Box::new(WorkflowAnswer::Preflight(Ok(
        PreflightResult::Check {
            runnable: true,
            report_json: json!({"language": "nextflow", "parts": [], "problems": [], "notes": []}),
            images: Vec::new(),
        },
    ))));
    assert!(matches!(
        prepare.next(IoResult::Event(Box::new(checked))),
        Ok(Next::Call(IoCall::Effect(_)))
    ));
    let inspected = Event::Workflow(Box::new(WorkflowAnswer::Preflight(Ok(
        PreflightResult::Inspect {
            form_json: json!({"schema": {}}),
            graph: WorkflowGraph::default(),
        },
    ))));
    let Next::Done(prepared) = prepare.next(IoResult::Event(Box::new(inspected))).unwrap() else {
        panic!("expected Prepared after empty image list");
    };
    assert_eq!(prepared.commit.as_deref(), Some(commit.as_str()));
    assert_eq!(prepared.entrypoint, "main.nf");
    assert_eq!(prepared.language, Some(StoredWorkflowLanguage::Nextflow));
    assert_eq!(prepared.files.len(), 2);

    // Blocked and unavailable answers map to Invalid and Unavailable respectively.
    let mut blocked = PrepareVersionOperation::new(
        (&auth, node_id),
        group_id,
        None,
        SourceInput::Git(git.clone()),
    );
    blocked.first().unwrap();
    let refused = Event::Outbound(OutboundEvent::GitFetched {
        result: Err(GitFetchError::Blocked("private address".into())),
    });
    assert!(matches!(
        blocked.next(IoResult::Event(Box::new(refused))),
        Err(CatalogError::Invalid(_))
    ));
    let mut missing_pass = git;
    missing_pass.url = "https://:secret@example.org/flows.git".into();
    assert!(matches!(
        check_git(&missing_pass),
        Err(CatalogError::Invalid(_))
    ));
    let _ = ComputeAnswer::Selected(None);
}

#[test]
fn validates_remote_drafts() {
    use aruna_core::calls::{ChildOutcome, IoCall, IoResult, Next};
    use aruna_core::effects::Effect;
    use aruna_core::operation::Operation;
    use aruna_core::outbound::{GitFetchResult, GitFetchedFile, OutboundEffect, OutboundEvent};

    let auth = AuthContext::new(
        UserId::local(Ulid::from_parts(1, 2), RealmId::from_bytes([1u8; 32])),
        RealmId::from_bytes([1u8; 32]),
    );
    let node_id = aruna_ops_identity::testing::node(2);
    let git_draft = Draft {
        language: StoredWorkflowLanguage::Nextflow,
        group_id: None,
        uwe_yaml: None,
        files: Vec::new(),
        entrypoint: None,
        git: Some(GitInput {
            url: "https://example.org/flows.git".into(),
            revision: Some("main".into()),
            path: None,
            entrypoint: None,
        }),
        objects: None,
    };
    let mut validate = ValidateDraftOperation::new(&auth, git_draft.clone()).with_node(node_id);
    let Next::Call(IoCall::Effect(effect)) = validate.first().unwrap() else {
        panic!("expected outbound git fetch");
    };
    assert!(matches!(
        *effect,
        Effect::Outbound(OutboundEffect::GitFetch(_))
    ));
    let fetched = Event::Outbound(OutboundEvent::GitFetched {
        result: Ok(GitFetchResult {
            commit: "aa".repeat(20),
            files: vec![GitFetchedFile {
                path: "main.nf".into(),
                content: b"workflow {}\n".to_vec(),
                executable: false,
            }],
        }),
    });
    let Next::Call(IoCall::Effect(effect)) =
        validate.next(IoResult::Event(Box::new(fetched))).unwrap()
    else {
        panic!("expected preflight check");
    };
    assert!(matches!(*effect, Effect::Workflow(_)));
    let checked = Event::Workflow(Box::new(WorkflowAnswer::Preflight(Ok(
        PreflightResult::Check {
            runnable: true,
            report_json: json!({"parts": [], "problems": [], "notes": []}),
            images: Vec::new(),
        },
    ))));
    validate.next(IoResult::Event(Box::new(checked))).unwrap();
    let inspected = Event::Workflow(Box::new(WorkflowAnswer::Preflight(Ok(
        PreflightResult::Inspect {
            form_json: json!({"schema": {}}),
            graph: WorkflowGraph::default(),
        },
    ))));
    let Next::Done(report) = validate.next(IoResult::Event(Box::new(inspected))).unwrap() else {
        panic!("expected DraftReport");
    };
    assert!(report.check.ok);
    assert_eq!(report.schema, Some(json!({})));

    // Conflicting sources and foreign-node bucket objects are rejected before I/O.
    let mut conflict = git_draft;
    conflict.files.push(SourceFile {
        path: "main.nf".into(),
        content: b"workflow {}\n".to_vec(),
        executable: false,
    });
    assert!(matches!(
        ValidateDraftOperation::new(&auth, conflict).first(),
        Err(CatalogError::Invalid(_))
    ));

    let objects_draft = Draft {
        language: StoredWorkflowLanguage::Cwl,
        group_id: None,
        uwe_yaml: None,
        files: Vec::new(),
        entrypoint: Some("hello.cwl".into()),
        git: None,
        objects: Some(ObjectsInput {
            bucket: "flows".into(),
            prefix: Some("v1/".into()),
            keys: Vec::new(),
            node_id: Some(node_id),
            entrypoint: None,
        }),
    };
    let mut check_objects =
        ValidateDraftOperation::new(&auth, objects_draft.clone()).with_node(node_id);
    assert!(matches!(
        check_objects.first(),
        Ok(Next::Call(IoCall::Child(_)))
    ));
    let read_files = IoResult::Child(ChildOutcome::new(Ok::<_, CatalogError>((
        vec![SourceFile {
            path: "hello.cwl".into(),
            content: CWL.as_bytes().to_vec(),
            executable: false,
        }],
        "hello.cwl".to_string(),
    ))));
    assert!(matches!(
        check_objects.next(read_files),
        Ok(Next::Call(IoCall::Effect(_)))
    ));

    let other_node = aruna_ops_identity::testing::node(9);
    assert!(matches!(
        ValidateDraftOperation::new(&auth, objects_draft)
            .with_node(other_node)
            .first(),
        Err(CatalogError::Invalid(_))
    ));
}

#[test]
fn extracts_git_tools() {
    use super::Access;
    use aruna_core::calls::{ChildOutcome, IoCall, IoResult, Next};
    use aruna_core::effects::Effect;
    use aruna_core::operation::Operation;
    use aruna_core::outbound::{GitFetchResult, GitFetchedFile, OutboundEffect, OutboundEvent};
    use aruna_ops_identity::realm::feature_gate::FeatureGateError;
    use std::collections::BTreeMap;

    let auth = AuthContext::new(
        UserId::local(Ulid::from_parts(1, 2), RealmId::from_bytes([1u8; 32])),
        RealmId::from_bytes([1u8; 32]),
    );
    let group_id = Ulid::from_parts(1, 9);
    let source = ExtractSource::Git {
        git: GitInput {
            url: "https://example.org/tools.git".into(),
            revision: Some("main".into()),
            path: None,
            entrypoint: None,
        },
        language: Some(StoredWorkflowLanguage::Nextflow),
    };
    let mut extract = ExtractToolsOperation::new(&auth, group_id, source, false);
    assert!(matches!(extract.first(), Ok(Next::Call(IoCall::Child(_)))));
    let access = BTreeMap::from([(
        group_id,
        Access {
            read: true,
            write: true,
        },
    )]);
    assert!(matches!(
        extract.next(IoResult::Child(ChildOutcome::new(Ok::<_, CatalogError>(
            access,
        )))),
        Ok(Next::Call(IoCall::Child(_)))
    ));
    let Next::Call(IoCall::Effect(effect)) = extract
        .next(IoResult::Child(ChildOutcome::new(
            Ok::<(), FeatureGateError>(()),
        )))
        .unwrap()
    else {
        panic!("expected outbound git fetch");
    };
    assert!(matches!(
        *effect,
        Effect::Outbound(OutboundEffect::GitFetch(_))
    ));
    let fetched = Event::Outbound(OutboundEvent::GitFetched {
        result: Ok(GitFetchResult {
            commit: "bb".repeat(20),
            files: vec![
                GitFetchedFile {
                    path: "main.nf".into(),
                    content: b"workflow {}\n".to_vec(),
                    executable: false,
                },
                GitFetchedFile {
                    path: "modules/a.nf".into(),
                    content: b"process A {}\n".to_vec(),
                    executable: false,
                },
            ],
        }),
    });
    let Next::Call(IoCall::Effect(effect)) =
        extract.next(IoResult::Event(Box::new(fetched))).unwrap()
    else {
        panic!("expected PreflightKind::ExtractTools");
    };
    let Effect::Workflow(workflow) = *effect else {
        panic!("expected workflow effect");
    };
    let WorkflowEffect::Preflight(PreflightKind::ExtractTools {
        entrypoint,
        language,
        ..
    }) = *workflow
    else {
        panic!("expected ExtractTools preflight");
    };
    assert_eq!(entrypoint, "main.nf");
    assert_eq!(language, StoredWorkflowLanguage::Nextflow.contract());
    let extracted = Event::Workflow(Box::new(WorkflowAnswer::Preflight(Ok(
        PreflightResult::ExtractTools {
            tools: vec![reverse_tool("main.nf")],
        },
    ))));
    let Next::Done(report) = extract.next(IoResult::Event(Box::new(extracted))).unwrap() else {
        panic!("expected ExtractReport");
    };
    assert_eq!(report.tools.len(), 1);
    assert_eq!(report.tools[0].record.files[0].path, "reverse/1/main.nf");
}

#[test]
fn object_files_checks() {
    use super::import::{MAX_GIT_FILES, ObjectFilesOperation};
    use aruna_core::bucket_read::GetBucketError;
    use aruna_core::calls::{ChildOutcome, IoCall, IoResult, Next};
    use aruna_core::operation::Operation;
    use aruna_core::structs::storage::blob::{BlobHeadKey, BucketInfo};
    use aruna_ops_data::s3::object::list::{
        ListBucketError, ListBucketResult, ListContinuationToken, ListedObject,
    };
    use aruna_ops_identity::auth::error::AuthorizeError;
    use std::time::UNIX_EPOCH;

    let realm_id = RealmId::from_bytes([1u8; 32]);
    let auth = AuthContext::new(UserId::local(Ulid::from_parts(1, 2), realm_id), realm_id);
    let node_id = aruna_ops_identity::testing::node(1);
    let group_id = Ulid::from_parts(1, 9);
    let info = BucketInfo {
        group_id,
        created_at: UNIX_EPOCH,
        created_by: auth.user_id,
        cors_configuration: None,
        storage_routing: Vec::new(),
        placement_policies: Vec::new(),
        placement_policy_generation: 0,
        compression: Default::default(),
        distribution: None,
    };
    let listed_object = |index: usize| ListedObject {
        head: BlobHeadKey {
            bucket: "flows".into(),
            key: format!("v1/file-{index}.nf"),
        },
        version_id: Ulid::from_parts(1, index as u128),
        location: None,
        source_metadata: None,
        referenced: false,
        kind: None,
        source_path: None,
        connector_id: None,
        origin_node_id: None,
        last_refresh: None,
        version_created_at: None,
        link: None,
    };

    // 1. Listing permission is enforced before any ListBucketOperation runs.
    let mut denied = ObjectFilesOperation::new(
        &auth,
        node_id,
        ObjectsInput {
            bucket: "flows".into(),
            prefix: Some("v1/".into()),
            keys: Vec::new(),
            node_id: Some(node_id),
            entrypoint: None,
        },
    );
    assert!(matches!(denied.first(), Ok(Next::Call(IoCall::Child(_)))));
    let Next::Call(IoCall::Child(_)) = denied
        .next(IoResult::Child(ChildOutcome::new(Ok::<
            BucketInfo,
            GetBucketError,
        >(info.clone()))))
        .unwrap()
    else {
        panic!("expected listing AuthorizeOperation child");
    };
    assert_eq!(
        denied.next(IoResult::Child(ChildOutcome::new(
            Err::<(), AuthorizeError>(AuthorizeError::PermissionDenied)
        ))),
        Err(CatalogError::Forbidden)
    );

    // 2. Listing processes page 1 keys before requesting page 2 (denied key stops immediately).
    let mut single_page = ObjectFilesOperation::new(
        &auth,
        node_id,
        ObjectsInput {
            bucket: "flows".into(),
            prefix: Some("v1/".into()),
            keys: Vec::new(),
            node_id: Some(node_id),
            entrypoint: Some("file-0.nf".into()),
        },
    );
    assert!(matches!(
        single_page.first(),
        Ok(Next::Call(IoCall::Child(_)))
    ));
    assert!(matches!(
        single_page.next(IoResult::Child(ChildOutcome::new(Ok::<
            BucketInfo,
            GetBucketError,
        >(info.clone())))),
        Ok(Next::Call(IoCall::Child(_)))
    ));
    assert!(matches!(
        single_page.next(IoResult::Child(ChildOutcome::new(
            Ok::<(), AuthorizeError>(())
        ))),
        Ok(Next::Call(IoCall::Child(_)))
    ));
    let page_one = ListBucketResult {
        objects: vec![listed_object(0)],
        common_prefixes: Vec::new(),
        continuation_token: Some(ListContinuationToken {
            last_key: b"k".to_vec(),
            last_common_prefix: None,
        }),
    };
    assert!(matches!(
        single_page.next(IoResult::Child(ChildOutcome::new(Ok::<
            ListBucketResult,
            ListBucketError,
        >(page_one)))),
        Ok(Next::Call(IoCall::Child(_)))
    ));
    assert_eq!(
        single_page.next(IoResult::Child(ChildOutcome::new(
            Err::<(), AuthorizeError>(AuthorizeError::PermissionDenied)
        ))),
        Err(CatalogError::Forbidden)
    );

    // 3. Listing exceeding MAX_GIT_FILES fails immediately without scanning further pages.
    let mut paged = ObjectFilesOperation::new(
        &auth,
        node_id,
        ObjectsInput {
            bucket: "flows".into(),
            prefix: Some("v1/".into()),
            keys: Vec::new(),
            node_id: Some(node_id),
            entrypoint: Some("main.nf".into()),
        },
    );
    assert!(matches!(paged.first(), Ok(Next::Call(IoCall::Child(_)))));
    assert!(matches!(
        paged.next(IoResult::Child(ChildOutcome::new(Ok::<
            BucketInfo,
            GetBucketError,
        >(info.clone())))),
        Ok(Next::Call(IoCall::Child(_)))
    ));
    assert!(matches!(
        paged.next(IoResult::Child(ChildOutcome::new(
            Ok::<(), AuthorizeError>(())
        ))),
        Ok(Next::Call(IoCall::Child(_)))
    ));
    let too_many: Vec<ListedObject> = (0..=MAX_GIT_FILES).map(listed_object).collect();
    let over_cap = ListBucketResult {
        objects: too_many,
        common_prefixes: Vec::new(),
        continuation_token: Some(ListContinuationToken {
            last_key: b"k".to_vec(),
            last_common_prefix: None,
        }),
    };
    assert!(matches!(
        paged.next(IoResult::Child(ChildOutcome::new(Ok::<
            ListBucketResult,
            ListBucketError,
        >(over_cap)))),
        Err(CatalogError::Invalid(_))
    ));

    // 4. Explicit keys exceeding the file limit fail immediately after bucket lookup.
    let mut many_keys = ObjectFilesOperation::new(
        &auth,
        node_id,
        ObjectsInput {
            bucket: "flows".into(),
            prefix: None,
            keys: (0..=MAX_GIT_FILES).map(|i| format!("f{i}.nf")).collect(),
            node_id: Some(node_id),
            entrypoint: Some("f0.nf".into()),
        },
    );
    assert!(matches!(
        many_keys.first(),
        Ok(Next::Call(IoCall::Child(_)))
    ));
    assert!(matches!(
        many_keys.next(IoResult::Child(ChildOutcome::new(Ok::<
            BucketInfo,
            GetBucketError,
        >(info)))),
        Err(CatalogError::Invalid(_))
    ));
}

#[test]
fn oversized_preflight_invalid() {
    use aruna_core::operation::Operation;
    let realm_id = RealmId::from_bytes([1u8; 32]);
    let auth = AuthContext::new(UserId::local(Ulid::from_parts(1, 2), realm_id), realm_id);
    // 7 MiB raw expands past the 8 MiB JSON/base64 preflight frame limit.
    let huge = SourceFile {
        path: "hello.cwl".into(),
        content: vec![b'x'; 7 * 1024 * 1024],
        executable: false,
    };
    let draft = Draft {
        language: StoredWorkflowLanguage::Cwl,
        group_id: None,
        uwe_yaml: None,
        files: vec![huge],
        entrypoint: Some("hello.cwl".into()),
        git: None,
        objects: None,
    };
    let result = ValidateDraftOperation::new(&auth, draft).first();
    assert!(
        matches!(result, Err(CatalogError::Invalid(_))),
        "{result:?}"
    );
}

// S3 folder marker objects under the prefix must be skipped so bucket imports pass path checks.
#[test]
fn skips_folder_markers() {
    use super::import::{ObjectFilesOperation, checked_files};
    use aruna_core::bucket_read::GetBucketError;
    use aruna_core::calls::{ChildOutcome, IoCall, IoResult, Next};
    use aruna_core::jobs::JobEvent;
    use aruna_core::operation::Operation;
    use aruna_core::stream::BackendStream;
    use aruna_core::structs::storage::blob::{BlobHeadKey, BucketInfo};
    use aruna_core::structs::storage::multipart::MultipartChecksumType;
    use aruna_core::structs::storage::object_read::ObjectInfo;
    use aruna_ops_data::s3::object::get::{GetObjectError, GetObjectResult};
    use aruna_ops_data::s3::object::list::{ListBucketError, ListBucketResult, ListedObject};
    use aruna_ops_identity::auth::error::AuthorizeError;
    use std::time::UNIX_EPOCH;

    let realm_id = RealmId::from_bytes([1u8; 32]);
    let auth = AuthContext::new(UserId::local(Ulid::from_parts(1, 2), realm_id), realm_id);
    let node_id = aruna_ops_identity::testing::node(1);
    let info = BucketInfo {
        group_id: Ulid::from_parts(1, 9),
        created_at: UNIX_EPOCH,
        created_by: auth.user_id,
        cors_configuration: None,
        storage_routing: Vec::new(),
        placement_policies: Vec::new(),
        placement_policy_generation: 0,
        compression: Default::default(),
        distribution: None,
    };
    let listed = |key: &str, idx: u128| ListedObject {
        head: BlobHeadKey {
            bucket: "flows".into(),
            key: key.into(),
        },
        version_id: Ulid::from_parts(1, idx),
        location: None,
        source_metadata: None,
        referenced: false,
        kind: None,
        source_path: None,
        connector_id: None,
        origin_node_id: None,
        last_refresh: None,
        version_created_at: None,
        link: None,
    };
    let found = || GetObjectResult {
        blob: BackendStream::empty(),
        location: None,
        metadata: Default::default(),
        info: ObjectInfo {
            size: 0,
            version_created_at: None,
            etag: None,
            checksum_type: MultipartChecksumType::FullObject,
            hashes: Default::default(),
            composite_hashes: Default::default(),
            part_count: None,
        },
        source_metadata: None,
        source_binding: None,
        last_refresh: None,
        version_id: None,
        resolved_version_id: None,
        resolved_range: None,
        source_policies: Vec::new(),
        served_source: None,
        reference_bound: true,
        holder_encrypted: false,
    };
    let mut op = ObjectFilesOperation::new(
        &auth,
        node_id,
        ObjectsInput {
            bucket: "flows".into(),
            prefix: Some("v1/".into()),
            keys: Vec::new(),
            node_id: Some(node_id),
            entrypoint: None,
        },
    );
    assert!(matches!(op.first(), Ok(Next::Call(IoCall::Child(_)))));
    op.next(IoResult::Child(ChildOutcome::new(Ok::<
        BucketInfo,
        GetBucketError,
    >(info))))
        .unwrap();
    op.next(IoResult::Child(ChildOutcome::new(
        Ok::<(), AuthorizeError>(()),
    )))
    .unwrap();
    let page = ListBucketResult {
        objects: vec![
            listed("v1/", 1),
            listed("v1/sub/", 2),
            listed("v1/hello.cwl", 3),
        ],
        common_prefixes: Vec::new(),
        continuation_token: None,
    };
    let mut step = op
        .next(IoResult::Child(ChildOutcome::new(Ok::<
            ListBucketResult,
            ListBucketError,
        >(page))))
        .unwrap();
    let (files, entry) = loop {
        match step {
            Next::Done(done) => break done,
            Next::Call(_) => {
                op.next(IoResult::Child(ChildOutcome::new(
                    Ok::<(), AuthorizeError>(()),
                )))
                .unwrap();
                op.next(IoResult::Child(ChildOutcome::new(Ok::<
                    GetObjectResult,
                    GetObjectError,
                >(
                    found()
                ))))
                .unwrap();
                let bytes = JobEvent::CollectedUpTo(Ok(Some(CWL.as_bytes().to_vec())));
                step = op
                    .next(IoResult::Event(Box::new(Event::Job(bytes))))
                    .unwrap();
            }
            other => panic!("unexpected step {other:?}"),
        }
    };
    let checked = checked_files(files, &entry);
    assert!(checked.is_ok(), "{checked:?}");
}

/// Grants `alice` viewer READ on `group_b` with `policies` so bucket `shared` enforces them.
async fn set_shared_policy(
    fixture: &Fixture,
    policies: Vec<aruna_core::request_policy::RequestPolicy>,
) {
    let realm_id = fixture.alice.realm_id;
    let actor = Actor {
        node_id: fixture.node,
        user_id: fixture.bob.user_id,
        realm_id,
    };
    let mut doc = GroupAuthorizationDocument::default_group_doc(
        fixture.bob.user_id,
        realm_id,
        fixture.group_b,
    );
    for role in doc.roles.values_mut() {
        if role.name == "viewer" {
            role.assigned_users.insert(fixture.alice.user_id);
        }
    }
    doc.policies = policies;
    write(
        &fixture.context,
        AUTH_KEYSPACE,
        fixture.group_b.to_bytes().to_vec(),
        doc.to_bytes(&actor).unwrap(),
    )
    .await;
}

// Importing or validating a workflow from another group's bucket enforces assistant-tool
// policies on both prefix listing and explicit keys, while REST and open groups still work.
#[tokio::test]
async fn tool_policy_imports() {
    use aruna_core::request_policy::{PolicyKind, RequestPolicy};
    use aruna_core::stream::BackendStream;
    use aruna_ops_data::s3::object::put::{PutObjectConfig, PutObjectInput, PutObjectOperation};
    use bytes::Bytes;

    let dir = tempfile::tempdir().unwrap();
    let memory = aruna_runner::testing::memory_context();
    let context = aruna_runner::testing::with_blob(&memory, dir.path()).await;
    let fixture = fixture_over(context);
    fixture.seed().await;
    aruna_runner::testing::seed_bucket(
        &fixture.context,
        "shared",
        fixture.group_b,
        fixture.bob.user_id,
        Vec::new(),
    )
    .await;
    let routing = aruna_runner::driver::node_routing(&fixture.context).snapshot(fixture.group_b);
    let put = PutObjectOperation::new(PutObjectConfig {
        user_id: fixture.bob.user_id,
        group_id: fixture.group_b,
        realm_id: fixture.bob.realm_id,
        node_id: fixture.node,
        request: PutObjectInput {
            bucket: "shared".into(),
            key: "flows/hello.cwl".into(),
            content_length: Some(CWL.len() as u64),
            body: Some(BackendStream::once(Bytes::from_static(CWL.as_bytes()))),
        },
        expected_checksums: Vec::new(),
        checksum_type: None,
        exists: false,
        version_source: None,
        preassigned_version_id: None,
        quota_ceiling: None,
        routing,
    });
    drive(put, &fixture.context).await.unwrap();

    let by_prefix = || ObjectsInput {
        bucket: "shared".into(),
        prefix: Some("flows/".into()),
        keys: Vec::new(),
        node_id: None,
        entrypoint: None,
    };
    let by_key = || ObjectsInput {
        bucket: "shared".into(),
        prefix: Some("flows/".into()),
        keys: vec!["flows/hello.cwl".into()],
        node_id: None,
        entrypoint: Some("hello.cwl".into()),
    };

    // Without policies on group_b, importing with an assistant tool works.
    set_shared_policy(&fixture, Vec::new()).await;
    let open = CreateWorkflowOperation::new(
        &fixture.alice,
        fixture.node,
        new_workflow(fixture.group_a, "open", SourceInput::Objects(by_prefix())),
    )
    .for_tool(Some("mcp:create_workflow".into()));
    let created = drive(open, &fixture.context).await.unwrap();

    // A rule forbidding mcp: refuses create, version publish and draft validation with the tool.
    let deny = RequestPolicy {
        policy_id: Ulid::from_parts(8, 9),
        name: "deny-mcp".to_string(),
        kind: PolicyKind::Deny,
        when: None,
        expression: "operation.startsWith('mcp:')".to_string(),
        enabled: true,
    };
    set_shared_policy(&fixture, vec![deny]).await;

    for objects in [by_prefix(), by_key()] {
        let refused = CreateWorkflowOperation::new(
            &fixture.alice,
            fixture.node,
            new_workflow(
                fixture.group_a,
                "mcp",
                SourceInput::Objects(objects.clone()),
            ),
        )
        .for_tool(Some("mcp:create_workflow".into()));
        assert_eq!(
            drive(refused, &fixture.context).await,
            Err(CatalogError::Forbidden)
        );
        let allowed = CreateWorkflowOperation::new(
            &fixture.alice,
            fixture.node,
            new_workflow(fixture.group_a, "rest", SourceInput::Objects(objects)),
        );
        assert!(drive(allowed, &fixture.context).await.is_ok());
    }

    let version_mcp = AddVersionOperation::new(
        (&fixture.alice, fixture.node),
        created.workflow_id,
        SourceInput::Objects(by_key()),
        None,
    )
    .for_tool(Some("mcp:publish_workflow_version".into()));
    assert_eq!(
        drive(version_mcp, &fixture.context).await,
        Err(CatalogError::Forbidden)
    );
    let version_rest = AddVersionOperation::new(
        (&fixture.alice, fixture.node),
        created.workflow_id,
        SourceInput::Objects(by_key()),
        None,
    );
    assert!(drive(version_rest, &fixture.context).await.is_ok());

    let draft = || Draft {
        language: StoredWorkflowLanguage::Cwl,
        group_id: None,
        uwe_yaml: None,
        files: Vec::new(),
        entrypoint: None,
        git: None,
        objects: Some(by_prefix()),
    };
    let check_mcp = ValidateDraftOperation::new(&fixture.alice, draft())
        .with_node(fixture.node)
        .for_tool(Some("mcp:validate_workflow".into()));
    assert_eq!(
        drive(check_mcp, &fixture.context).await,
        Err(CatalogError::Forbidden)
    );
    let check_rest = ValidateDraftOperation::new(&fixture.alice, draft()).with_node(fixture.node);
    assert!(drive(check_rest, &fixture.context).await.unwrap().check.ok);
}
