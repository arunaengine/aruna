//! Composed `.uwe.yaml` workflows: takes the `aruna` key off each step and checks its settings,
//! then lowers the rest to wir with uwe and turns every finding into a diagnostic with a pointer.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::{BTreeMap, HashMap, HashSet};
use std::path::Path;

use aruna_workflow_contract::preflight::{
    ComposedLowering, Diagnostic, DiagnosticPointer, EdgePointer, GraphEdge, GraphNode, NodeKind,
    Severity, SourceFile, WorkflowGraph,
};
use aruna_workflow_contract::settings::{ArunaStepSettings, SETTINGS_KEY};
use serde_json::Value;
use task_model::Digest;
use tool_definition::{Definition, Fit};
use uwe::tools::composed::{ComposedWorkflow, from_json};
use uwe::tools::{Lowered, LoweringError, ToolLibrary, lower};
use wir::{Content, Document, Kind, Op, Type, TypeDef};

/// A composed workflow without its `aruna` keys, and what they held.
pub struct Stripped {
    /// The workflow as JSON text, which reads as YAML too; empty when the text is no YAML.
    pub document: String,
    pub value: Option<Value>,
    pub settings: BTreeMap<String, ArunaStepSettings>,
    pub diagnostics: Vec<Diagnostic>,
}

impl Stripped {
    pub fn errors(&self) -> impl Iterator<Item = &Diagnostic> {
        (self.diagnostics.iter()).filter(|diagnostic| diagnostic.severity == Severity::Error)
    }
}

/// Removes the `aruna` key of every step and reads and checks the settings it held.
pub fn strip_settings(text: &str) -> Stripped {
    let mut stripped = Stripped {
        document: String::new(),
        value: None,
        settings: BTreeMap::new(),
        diagnostics: Vec::new(),
    };
    let mut value = match tool_definition::yaml::read(text) {
        Ok(value) => value,
        Err(message) => {
            stripped
                .diagnostics
                .push(error(message, DiagnosticPointer::default()));
            return stripped;
        }
    };
    let steps = (value.get_mut("steps")).and_then(Value::as_object_mut);
    for (id, step) in steps.into_iter().flatten() {
        let Some(given) = step
            .as_object_mut()
            .and_then(|step| step.remove(SETTINGS_KEY))
        else {
            continue;
        };
        let pointer = |field: String| DiagnosticPointer {
            line: step_line(text, id, Some(SETTINGS_KEY)),
            node: Some(id.clone()),
            edge: None,
            field: Some(field),
        };
        match ArunaStepSettings::from_value(given) {
            Err(issue) => {
                let message = format!("step {id}: {}", issue.message);
                stripped
                    .diagnostics
                    .push(error(message, pointer(issue.field)));
            }
            Ok(settings) => {
                let issues = settings.validate();
                for issue in &issues {
                    let message = format!("step {id}: {} {}", issue.field, issue.message);
                    let field = format!("{SETTINGS_KEY}.{}", issue.field);
                    stripped.diagnostics.push(error(message, pointer(field)));
                }
                if issues.is_empty() && !settings.is_empty() {
                    stripped.settings.insert(id.clone(), settings);
                }
            }
        }
    }
    stripped.document = value.to_string();
    stripped.value = Some(value);
    stripped
}

/// Checks and lowers a composed workflow with the catalog tools, whose source files lie in
/// `folder`, and gives the wir document when nothing refuses it.
pub fn lower_composed(text: &str, catalog: &[Value], folder: &Path) -> ComposedLowering {
    let stripped = strip_settings(text);
    let mut lowering = ComposedLowering {
        diagnostics: stripped.diagnostics,
        step_settings: stripped.settings,
        ..ComposedLowering::default()
    };
    let Some(value) = stripped.value else {
        return lowering;
    };
    let mut workflow = match from_json(&value) {
        Ok(workflow) => workflow,
        Err(message) => {
            let pointer = pointer_of(text, &message);
            lowering.diagnostics.push(error(message, pointer));
            return lowering;
        }
    };
    let mut library = ToolLibrary::new();
    // Relative source addresses of the tools resolve in `folder`.
    let origin = folder.join("catalog");
    for (index, tool) in catalog.iter().enumerate() {
        match serde_json::from_value::<Definition>(tool.clone()) {
            Ok(definition) => {
                library.add(definition, Some(origin.clone()));
            }
            Err(problem) => {
                let message = format!("catalog tool {index} is no tool definition: {problem}");
                lowering
                    .diagnostics
                    .push(warning(message, DiagnosticPointer::default()));
            }
        }
    }
    for reference in &workflow.references {
        let message =
            format!("the tool files of {reference} are not read here; the catalog gives the tools");
        lowering
            .diagnostics
            .push(warning(message, DiagnosticPointer::default()));
    }
    lowering.graph = placed_graph(&workflow, text);
    if let Err(message) = workflow.resolve(&mut library, None) {
        let pointer = pointer_of(text, &message);
        lowering.diagnostics.push(error(message, pointer));
        return lowering;
    }
    lowering.graph = placed_graph(&workflow, text);
    lowering.step_names = step_names(&workflow, &library);
    let tools = workflow.used_tools(&library);
    let report = tool_definition::graph::check(&workflow.graph_with(&tools), &tools);
    lowering.check_json = serde_json::to_value(&report).ok();
    for node in &report.nodes {
        for finding in node
            .findings
            .iter()
            .filter(|finding| finding.fit != Fit::Fits)
        {
            let key = finding
                .reason
                .contains("extra_args")
                .then_some("extra_args");
            let pointer = DiagnosticPointer {
                line: step_line(text, &node.id, key),
                node: Some(node.id.clone()),
                field: key.map(str::to_owned),
                ..DiagnosticPointer::default()
            };
            let message = format!("step {}: {}", node.id, finding.reason);
            lowering
                .diagnostics
                .push(by_fit(finding.fit, message, pointer));
        }
    }
    for (edge, check) in workflow.graph.edges.iter().zip(&report.edges) {
        let ends = EdgePointer {
            from: format!("{}/{}", edge.from.node, edge.from.port),
            to: format!("{}/{}", edge.to.node, edge.to.port),
        };
        for finding in check
            .findings
            .iter()
            .filter(|finding| finding.fit != Fit::Fits)
        {
            let pointer = DiagnosticPointer {
                line: step_line(text, &edge.to.node, Some("in")),
                node: Some(edge.to.node.clone()),
                edge: Some(ends.clone()),
                field: None,
            };
            let message = format!("{} -> {}: {}", ends.from, ends.to, finding.reason);
            lowering
                .diagnostics
                .push(by_fit(finding.fit, message, pointer));
        }
    }
    if report.fit == Fit::DoesNotFit || stripped_errors(&lowering) {
        return lowering;
    }
    let generated = folder.join("generated");
    match lower(&workflow, &library, (folder, &generated)) {
        Ok(mut lowered) => {
            lowering.files = wrapper_files(folder, &mut lowered);
            let default_errors = prepare_file_defaults(text, &workflow, &mut lowered.document);
            if !default_errors.is_empty() {
                lowering.diagnostics.extend(default_errors);
            } else {
                match serde_json::to_value(&lowered.document) {
                    Ok(document) => lowering.wir_json = Some(document),
                    Err(problem) => {
                        let message = format!("the wir document does not write as JSON: {problem}");
                        lowering
                            .diagnostics
                            .push(error(message, DiagnosticPointer::default()));
                    }
                }
            }
        }
        Err(LoweringError::Node { node, reason }) => {
            let key = reason.contains("extra_args").then_some("extra_args");
            let pointer = DiagnosticPointer {
                line: step_line(text, &node, key),
                node: Some(node.clone()),
                field: key.map(str::to_owned),
                ..DiagnosticPointer::default()
            };
            lowering
                .diagnostics
                .push(error(format!("step {node}: {reason}"), pointer));
        }
        Err(other) => {
            let message = other.to_string();
            lowering
                .diagnostics
                .push(error(message, DiagnosticPointer::default()));
        }
    }
    lowering
}

/// The scripts that lowering made around tools, named from the folder of the wir, as are the tools
/// inside them: a run writes both beside the wir, while `folder` is gone by then.
fn wrapper_files(folder: &Path, lowered: &mut Lowered) -> Vec<SourceFile> {
    let inside = format!("{}/", folder.display());
    let mut files = Vec::with_capacity(lowered.files.len());
    for (path, script) in &lowered.files {
        let content = script.replace(&inside, "../").into_bytes();
        let digest = Digest::sha256(&content);
        let ending = path.extension().unwrap_or_default().display();
        let named = format!("generated/{}.{ending}", &digest.hex()[..12]);
        for source in &mut lowered.document.sources {
            if Path::new(&source.location) == path {
                source.location = named.clone();
                source.digest = Some(digest.to_string());
            }
        }
        // Steps of one tool with the same inputs share their script.
        if files.iter().all(|file: &SourceFile| file.path != named) {
            files.push(SourceFile {
                path: named,
                content,
                executable: false,
            });
        }
    }
    files
}

fn stripped_errors(lowering: &ComposedLowering) -> bool {
    (lowering.diagnostics.iter()).any(|diagnostic| diagnostic.severity == Severity::Error)
}

/// The `aruna` settings of one step, with the names its tasks may carry as their step.
#[derive(Clone, Debug, PartialEq)]
pub struct StepMatch {
    pub step: String,
    /// The step id, and for a step that wraps a workflow the id and title of its tool, as uwe
    /// names such tasks after their process, rule or template.
    pub names: Vec<String>,
    pub settings: ArunaStepSettings,
}

fn step_names(workflow: &ComposedWorkflow, library: &ToolLibrary) -> BTreeMap<String, Vec<String>> {
    let named = workflow.graph.nodes.iter().map(|node| {
        let mut names = vec![node.id.clone()];
        match library.get(&node.tool, Some(&node.version)) {
            // A tool with a command of its own runs as a task that is named after its step.
            Some(found) if found.definition.runs_command() => {
                let own = sanitized_name(&node.id);
                names.extend((own != node.id).then_some(own));
            }
            Some(found) => {
                names.push(found.definition.id.clone());
                names.push(found.definition.title.clone());
                // The process of a Nextflow tool, in the workflow that uwe writes for it.
                names.push(format!("node_{}", found.definition.title));
            }
            None => {}
        }
        (node.id.clone(), names)
    });
    named.collect()
}

/// The settings by step with tool names for every composed step, so sibling steps using the same
/// tool with default settings are flagged as ambiguous rather than inheriting an override. A
/// stored workflow runs from its lowered form, for which `lowered` has the names.
pub fn step_matches(
    entry: &Path,
    settings: &BTreeMap<String, ArunaStepSettings>,
    lowered: &BTreeMap<String, Vec<String>>,
) -> Result<Vec<StepMatch>, String> {
    if settings.is_empty() {
        return Ok(Vec::new());
    }
    let mut names = lowered.clone();
    if uwe::tools::composed::is_composed(entry) {
        let mut library = ToolLibrary::new();
        let workflow = uwe::tools::composed::load(entry, &mut library)?;
        names = step_names(&workflow, &library);
    }
    for step in settings.keys() {
        let own = || vec![step.clone()];
        names.entry(step.clone()).or_insert_with(own);
    }
    let matches = names.into_iter().map(|(step, names)| StepMatch {
        settings: settings.get(&step).cloned().unwrap_or_default(),
        step,
        names,
    });
    Ok(matches.collect())
}

/// The step names allowed open network access, refusing any override whose tool aliases also
/// match a sibling step that keeps network isolation.
pub fn allowed_network_steps(matches: &[StepMatch]) -> Result<Vec<String>, String> {
    let mut allowed = Vec::new();
    for entry in matches
        .iter()
        .filter(|entry| entry.settings.execution.network == Some(true))
    {
        for other in matches.iter().filter(|other| {
            other.step != entry.step && other.settings.execution.network != Some(true)
        }) {
            if let Some(shared) = entry
                .names
                .iter()
                .find(|name| other.names.iter().any(|candidate| candidate == *name))
            {
                return Err(format!(
                    "step {} enables network access while step {} shares tool name {shared} with \
                     network isolated; give them distinct tools",
                    entry.step, other.step
                ));
            }
        }
        for name in &entry.names {
            if !allowed.contains(name) {
                allowed.push(name.clone());
            }
        }
    }
    Ok(allowed)
}

/// The settings of the tasks of `step`, as uwe names it. Two steps that share a name but not
/// their settings cannot be told apart, which is refused rather than guessed.
pub fn settings_for(
    matches: &[StepMatch],
    step: &str,
) -> Result<Option<ArunaStepSettings>, String> {
    let named = |name: &String| {
        name == step || step.ends_with(&format!(".{name}")) || step.ends_with(&format!(":{name}"))
    };
    let found: Vec<&StepMatch> = (matches.iter())
        .filter(|entry| entry.names.iter().any(named))
        .collect();
    match found.as_slice() {
        [] => Ok(None),
        [first, rest @ ..] if rest.iter().all(|other| other.settings == first.settings) => {
            Ok(Some(first.settings.clone()))
        }
        several => {
            let steps: Vec<&str> = several.iter().map(|entry| entry.step.as_str()).collect();
            Err(format!(
                "the steps {} run tasks named {step} with different Aruna settings, and uwe \
                 does not say which step a task belongs to; give them distinct tools",
                steps.join(", ")
            ))
        }
    }
}

/// The step graph of a composed workflow: its inputs, steps, outputs and the edges between.
pub fn graph_of(workflow: &ComposedWorkflow) -> WorkflowGraph {
    let mut graph = WorkflowGraph::default();
    for input in &workflow.inputs {
        let id = format!("input:{}", input.name);
        graph.nodes.push(node(&id, &input.name, NodeKind::Input));
        for end in &input.to {
            graph.edges.push(GraphEdge {
                from: id.clone(),
                to: end.node.clone(),
                from_port: Some(input.name.clone()),
                to_port: Some(end.port.clone()),
            });
        }
    }
    for step in &workflow.graph.nodes {
        let mut entry = node(&step.id, &step.id, NodeKind::Step);
        entry.tool = Some(step.tool.clone());
        entry.version = (!step.version.is_empty()).then(|| step.version.clone());
        graph.nodes.push(entry);
    }
    for edge in &workflow.graph.edges {
        graph.edges.push(GraphEdge {
            from: edge.from.node.clone(),
            to: edge.to.node.clone(),
            from_port: Some(edge.from.port.clone()),
            to_port: Some(edge.to.port.clone()),
        });
    }
    for output in &workflow.outputs {
        let id = format!("output:{}", output.name);
        graph.nodes.push(node(&id, &output.name, NodeKind::Output));
        graph.edges.push(GraphEdge {
            from: output.from.node.clone(),
            to: id,
            from_port: Some(output.from.port.clone()),
            to_port: Some(output.name.clone()),
        });
    }
    graph
}

fn node(id: &str, label: &str, kind: NodeKind) -> GraphNode {
    GraphNode {
        id: id.to_owned(),
        label: label.to_owned(),
        kind,
        tool: None,
        version: None,
        file: None,
        line: None,
    }
}

/// The step graph with the line of each step in the composed text.
fn placed_graph(workflow: &ComposedWorkflow, text: &str) -> WorkflowGraph {
    let mut graph = graph_of(workflow);
    for step in (graph.nodes.iter_mut()).filter(|node| node.kind == NodeKind::Step) {
        step.line = step_line(text, &step.id, None);
    }
    graph
}

/// The line of a step in the `steps` mapping, or of one of its keys, counting from 1.
pub fn step_line(text: &str, step: &str, key: Option<&str>) -> Option<u32> {
    let lines: Vec<&str> = text.lines().collect();
    let indent = |line: &str| line.len() - line.trim_start().len();
    let opens = |line: &str, name: &str| {
        let trimmed = line.trim_start();
        let quoted = [
            format!("{name}:"),
            format!("\"{name}\":"),
            format!("'{name}':"),
        ];
        quoted
            .iter()
            .any(|start| trimmed.starts_with(start.as_str()))
    };
    let steps = lines
        .iter()
        .position(|line| indent(line) == 0 && opens(line, "steps"))?;
    let mut found = None;
    let mut step_depth = None;
    for (number, line) in lines.iter().enumerate().skip(steps + 1) {
        if line.trim().is_empty() || line.trim_start().starts_with('#') {
            continue;
        }
        let current = indent(line);
        if current == 0 {
            break;
        }
        // A step may hold a key with the name of another step.
        if current == *step_depth.get_or_insert(current) && opens(line, step) {
            found = Some((number, current));
            break;
        }
    }
    let (start, depth) = found?;
    let Some(key) = key else {
        return u32::try_from(start + 1).ok();
    };
    let mut child_depth = None;
    for (number, line) in lines.iter().enumerate().skip(start + 1) {
        if line.trim().is_empty() || line.trim_start().starts_with('#') {
            continue;
        }
        let current = indent(line);
        if current <= depth {
            break;
        }
        if current == *child_depth.get_or_insert(current) && opens(line, key) {
            return u32::try_from(number + 1).ok();
        }
    }
    u32::try_from(start + 1).ok()
}

fn prepare_file_defaults(
    text: &str,
    workflow: &ComposedWorkflow,
    document: &mut Document,
) -> Vec<Diagnostic> {
    let mut active = HashSet::new();
    let mut memo = HashMap::new();
    let mut graph_skips = HashSet::new();
    let mut op_skips = HashSet::new();
    for (graph_index, graph) in document.graphs.iter().enumerate() {
        for port in &graph.inputs {
            let skip = port.default.is_none()
                || port_data_only(document, &graph.name, &port.name, &mut active, &mut memo)
                || !holds_files(&port.r#type, &document.types, &mut HashSet::new());
            if skip {
                graph_skips.insert((graph_index, port.name.clone()));
            }
        }
        for (op_index, op) in graph.ops.iter().enumerate() {
            for port in &op.inputs {
                let skip = port.default.is_none()
                    || op_data_only(document, op, &port.name, &mut active, &mut memo)
                    || !holds_files(&port.r#type, &document.types, &mut HashSet::new());
                if skip {
                    op_skips.insert((graph_index, op_index, port.name.clone()));
                }
            }
        }
    }

    let mut diagnostics = Vec::new();
    let mut seen_ports = HashSet::new();
    let types = &document.types;
    for (graph_index, graph) in document.graphs.iter_mut().enumerate() {
        for port in &mut graph.inputs {
            if graph_skips.contains(&(graph_index, port.name.clone())) {
                continue;
            }
            let Some(default) = port.default.as_mut() else {
                continue;
            };
            let file_only = only_files(&port.r#type, types, &mut HashSet::new());
            if let Some(location) = prepare_default_value(default, file_only, false)
                && seen_ports.insert((None, port.name.clone()))
            {
                let pointer = DiagnosticPointer {
                    field: Some(port.name.clone()),
                    ..DiagnosticPointer::default()
                };
                diagnostics.push(error(
                    format!(
                        "input {}: file default {location:?} must use a portable URI or inline \
                         contents, not a local filesystem path",
                        port.name
                    ),
                    pointer,
                ));
            }
        }
        for (op_index, op) in graph.ops.iter_mut().enumerate() {
            let step = step_name(workflow, &op.path);
            for port in &mut op.inputs {
                if op_skips.contains(&(graph_index, op_index, port.name.clone())) {
                    continue;
                }
                let Some(default) = port.default.as_mut() else {
                    continue;
                };
                let file_only = only_files(&port.r#type, types, &mut HashSet::new());
                if let Some(location) = prepare_default_value(default, file_only, false)
                    && seen_ports.insert((Some(step.clone()), port.name.clone()))
                {
                    let pointer = DiagnosticPointer {
                        line: step_line(text, &step, None),
                        node: Some(step.clone()),
                        field: Some(port.name.clone()),
                        ..DiagnosticPointer::default()
                    };
                    diagnostics.push(error(
                        format!(
                            "step {step}: input {} default {location:?} must use a portable URI \
                             or inline contents, not a local filesystem path",
                            port.name
                        ),
                        pointer,
                    ));
                }
            }
        }
    }
    diagnostics
}

fn port_data_only(
    document: &Document,
    graph_name: &str,
    port: &str,
    active: &mut HashSet<(String, String)>,
    memo: &mut HashMap<(String, String), bool>,
) -> bool {
    let key = (graph_name.to_owned(), port.to_owned());
    if let Some(&cached) = memo.get(&key) {
        return cached;
    }
    if !active.insert(key.clone()) {
        return false;
    }
    let result = document
        .graphs
        .iter()
        .find(|graph| graph.name == graph_name)
        .is_some_and(|graph| {
            let outgoing: Vec<_> = graph
                .edges
                .iter()
                .filter(|edge| edge.from.op.is_none() && edge.from.port == port)
                .collect();
            !outgoing.is_empty()
                && outgoing.iter().all(|edge| {
                    let Some(op_name) = edge.to.op.as_deref() else {
                        return false;
                    };
                    let Some(op) = graph.ops.iter().find(|op| op.path == op_name) else {
                        return false;
                    };
                    op_data_only(document, op, &edge.to.port, active, memo)
                })
        });
    active.remove(&key);
    memo.insert(key, result);
    result
}

fn op_data_only(
    document: &Document,
    op: &Op,
    port: &str,
    active: &mut HashSet<(String, String)>,
    memo: &mut HashMap<(String, String), bool>,
) -> bool {
    match &op.kind {
        Kind::Task(task) => {
            let staged_file = task
                .files
                .iter()
                .any(|staged| matches!(&staged.value, Content::Input { input } if input == port));
            if staged_file {
                return false;
            }
            let is_param = task
                .parameter_schema
                .as_ref()
                .is_some_and(|schema| schema.inputs.values().any(|name| name == port));
            let plain_container = task.replaces_entrypoint
                && op
                    .inputs
                    .iter()
                    .find(|item| item.name == port)
                    .is_some_and(|item| {
                        !has_file_type(&item.r#type, &document.types, &mut HashSet::new())
                    });
            is_param || plain_container
        }
        Kind::Map(map) => port_data_only(document, &map.body, port, active, memo),
        Kind::Call(call) => port_data_only(document, &call.graph, port, active, memo),
        Kind::Branch(branch) => {
            port != branch.condition && port_data_only(document, &branch.body, port, active, memo)
        }
        _ => false,
    }
}

fn step_name(workflow: &ComposedWorkflow, op_path: &str) -> String {
    if let Some(found) = workflow.graph.nodes.iter().find(|node| node.id == op_path) {
        return found.id.clone();
    }
    if let Some(found) = workflow
        .graph
        .nodes
        .iter()
        .find(|node| sanitized_name(&node.id) == op_path)
    {
        return found.id.clone();
    }
    op_path.to_owned()
}

fn sanitized_name(text: &str) -> String {
    let named: String = (text.chars())
        .map(|character| match character {
            '|' | '/' => '.',
            character
                if character.is_ascii_alphanumeric() || matches!(character, '_' | '-' | '.') =>
            {
                character
            }
            _ => '_',
        })
        .collect();
    match named.is_empty() {
        true => "_".to_owned(),
        false => named,
    }
}

fn holds_files(value_type: &Type, definitions: &[TypeDef], visited: &mut HashSet<String>) -> bool {
    match value_type {
        Type::File(_) | Type::Directory | Type::Dynamic => true,
        Type::Null | Type::Bool | Type::Int | Type::Float | Type::String | Type::Enum(_) => false,
        Type::Optional(inner) => holds_files(inner, definitions, visited),
        Type::Array(array_type) => holds_files(&array_type.items, definitions, visited),
        Type::Map(map_type) => holds_files(&map_type.value, definitions, visited),
        Type::Record(fields) => fields
            .iter()
            .any(|field| holds_files(&field.r#type, definitions, visited)),
        Type::Union(members) | Type::Tuple(members) => members
            .iter()
            .any(|member| holds_files(member, definitions, visited)),
        Type::Named(name) => {
            if !visited.insert(name.clone()) {
                return false;
            }
            let found = definitions
                .iter()
                .find(|definition| &definition.name == name)
                .is_some_and(|definition| holds_files(&definition.r#type, definitions, visited));
            visited.remove(name);
            found
        }
    }
}

fn has_file_type(
    value_type: &Type,
    definitions: &[TypeDef],
    visited: &mut HashSet<String>,
) -> bool {
    match value_type {
        Type::File(_) | Type::Directory => true,
        Type::Optional(inner) => has_file_type(inner, definitions, visited),
        Type::Array(array_type) => has_file_type(&array_type.items, definitions, visited),
        Type::Map(map_type) => has_file_type(&map_type.value, definitions, visited),
        Type::Record(fields) => fields
            .iter()
            .any(|field| has_file_type(&field.r#type, definitions, visited)),
        Type::Union(members) | Type::Tuple(members) => members
            .iter()
            .any(|member| has_file_type(member, definitions, visited)),
        Type::Named(name) => {
            if !visited.insert(name.clone()) {
                return false;
            }
            let found = definitions
                .iter()
                .find(|definition| &definition.name == name)
                .is_some_and(|definition| has_file_type(&definition.r#type, definitions, visited));
            visited.remove(name);
            found
        }
        Type::Null
        | Type::Bool
        | Type::Int
        | Type::Float
        | Type::String
        | Type::Enum(_)
        | Type::Dynamic => false,
    }
}

fn only_files(value_type: &Type, definitions: &[TypeDef], visited: &mut HashSet<String>) -> bool {
    match value_type {
        Type::File(_) | Type::Directory => true,
        Type::Optional(inner) => only_files(inner, definitions, visited),
        Type::Array(array_type) => only_files(&array_type.items, definitions, visited),
        Type::Tuple(members) => {
            !members.is_empty()
                && members
                    .iter()
                    .all(|member| only_files(member, definitions, visited))
        }
        Type::Union(members) => {
            let non_null: Vec<&Type> = members
                .iter()
                .filter(|member| !matches!(member, Type::Null))
                .collect();
            !non_null.is_empty()
                && non_null
                    .iter()
                    .all(|member| only_files(member, definitions, visited))
        }
        Type::Named(name) => {
            if !visited.insert(name.clone()) {
                return false;
            }
            let found = definitions
                .iter()
                .find(|definition| &definition.name == name)
                .is_some_and(|definition| only_files(&definition.r#type, definitions, visited));
            visited.remove(name);
            found
        }
        Type::Null
        | Type::Bool
        | Type::Int
        | Type::Float
        | Type::String
        | Type::Enum(_)
        | Type::Record(_)
        | Type::Map(_)
        | Type::Dynamic => false,
    }
}

fn prepare_default_value(
    value: &mut Value,
    bare_string: bool,
    nested_child: bool,
) -> Option<String> {
    match value {
        Value::String(text) if bare_string => (!is_portable_location(text)).then(|| text.clone()),
        Value::Array(items) => items
            .iter_mut()
            .find_map(|item| prepare_default_value(item, bare_string, nested_child)),
        Value::Object(fields) => {
            let kind = fields
                .get("class")
                .and_then(Value::as_str)
                .map(str::to_owned);
            if let Some(kind @ ("File" | "Directory")) = kind.as_deref() {
                let present: Vec<&Value> = ["location", "path"]
                    .into_iter()
                    .filter_map(|key| fields.get(key).filter(|entry| !entry.is_null()))
                    .collect();
                let all_blank = !present.is_empty()
                    && present
                        .iter()
                        .all(|entry| entry.as_str().is_some_and(|raw| raw.starts_with("_:")));
                let has_inline = match kind {
                    "File" => fields.get("contents").and_then(Value::as_str).is_some(),
                    "Directory" => fields.get("listing").and_then(Value::as_array).is_some(),
                    _ => false,
                };
                if all_blank && has_inline {
                    let has_basename = fields
                        .get("basename")
                        .and_then(Value::as_str)
                        .is_some_and(|name| !name.is_empty());
                    if !has_basename {
                        let fallback = present
                            .first()
                            .and_then(|entry| entry.as_str())
                            .and_then(|raw| raw.strip_prefix("_:"))
                            .filter(|name| {
                                !name.is_empty()
                                    && *name != "."
                                    && *name != ".."
                                    && !name.contains(['/', '\\', '\0'])
                            })
                            .map(str::to_owned);
                        if let Some(name) = fallback {
                            fields.insert("basename".into(), Value::String(name));
                        } else if nested_child {
                            return Some(
                                present[0]
                                    .as_str()
                                    .map_or_else(|| present[0].to_string(), str::to_owned),
                            );
                        }
                    }
                    fields.remove("location");
                    fields.remove("path");
                }
                for key in ["location", "path"] {
                    if let Some(entry) = fields.get(key)
                        && !entry.is_null()
                    {
                        if entry.as_str().is_some_and(is_portable_location) {
                            continue;
                        }
                        return Some(
                            entry
                                .as_str()
                                .map_or_else(|| entry.to_string(), str::to_owned),
                        );
                    }
                }
                for key in ["listing", "secondaryFiles", "secondary_files"] {
                    if let Some(nested) = fields.get_mut(key)
                        && let Some(found) = prepare_default_value(nested, false, true)
                    {
                        return Some(found);
                    }
                }
                return None;
            }
            fields
                .values_mut()
                .find_map(|item| prepare_default_value(item, false, false))
        }
        _ => None,
    }
}

fn is_portable_location(text: &str) -> bool {
    if text.is_empty() {
        return false;
    }
    let Some((scheme, rest)) = text.split_once("://") else {
        return false;
    };
    let valid_scheme = scheme
        .bytes()
        .next()
        .is_some_and(|byte| byte.is_ascii_alphabetic())
        && scheme
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'+' | b'-' | b'.'));
    valid_scheme && !rest.is_empty() && !scheme.eq_ignore_ascii_case("file")
}

/// A pointer to the step a uwe message names as `step <id>: ...`.
fn pointer_of(text: &str, message: &str) -> DiagnosticPointer {
    let parsed = (message.strip_prefix("step ")).and_then(|rest| rest.split_once(':'));
    let step = parsed.map(|(id, _)| id.to_owned());
    let key = parsed
        .is_some_and(|(_, tail)| tail.contains("extra_args"))
        .then_some("extra_args");
    DiagnosticPointer {
        line: step.as_deref().and_then(|id| step_line(text, id, key)),
        node: step,
        field: key.map(str::to_owned),
        ..DiagnosticPointer::default()
    }
}

fn by_fit(fit: Fit, message: String, pointer: DiagnosticPointer) -> Diagnostic {
    match fit {
        Fit::DoesNotFit => error(message, pointer),
        Fit::Unknown | Fit::Fits => warning(message, pointer),
    }
}

pub fn error(message: impl Into<String>, pointer: DiagnosticPointer) -> Diagnostic {
    Diagnostic {
        severity: Severity::Error,
        message: message.into(),
        pointer,
    }
}

pub fn warning(message: impl Into<String>, pointer: DiagnosticPointer) -> Diagnostic {
    Diagnostic {
        severity: Severity::Warning,
        message: message.into(),
        pointer,
    }
}

#[cfg(test)]
#[path = "composed_tests.rs"]
mod tests;
