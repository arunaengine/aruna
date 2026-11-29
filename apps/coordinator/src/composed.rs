//! Composed `.uwe.yaml` workflows: takes the `aruna` key off each step and checks its settings,
//! then lowers the rest to wir with uwe and turns every finding into a diagnostic with a pointer.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::{BTreeMap, HashMap, HashSet};
use std::path::Path;

use aruna_workflow_contract::preflight::{
    ComposedLowering, Diagnostic, DiagnosticPointer, EdgePointer, GraphEdge, GraphNode, NodeKind,
    Severity, WorkflowGraph,
};
use aruna_workflow_contract::settings::{ArunaStepSettings, SETTINGS_KEY};
use serde_json::Value;
use tool_definition::{Definition, Fit};
use uwe::tools::composed::{ComposedWorkflow, from_json};
use uwe::tools::{LoweringError, ToolLibrary, lower};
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
    lowering.graph = graph_of(&workflow);
    if let Err(message) = workflow.resolve(&mut library, None) {
        let pointer = pointer_of(text, &message);
        lowering.diagnostics.push(error(message, pointer));
        return lowering;
    }
    lowering.graph = graph_of(&workflow);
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

fn stripped_errors(lowering: &ComposedLowering) -> bool {
    (lowering.diagnostics.iter()).any(|diagnostic| diagnostic.severity == Severity::Error)
}

/// The `aruna` settings of one step, with the names its tasks may carry as their step.
#[derive(Clone, Debug, PartialEq)]
pub struct StepMatch {
    pub step: String,
    /// The step id, and for a composed step the id and title of its tool, as uwe names the
    /// tasks of a tool after its process, rule or template.
    pub names: Vec<String>,
    pub settings: ArunaStepSettings,
}

/// The settings by step with tool names for every composed step, so sibling steps using the same
/// tool with default settings are flagged as ambiguous rather than inheriting an override.
pub fn step_matches(
    entry: &Path,
    settings: &BTreeMap<String, ArunaStepSettings>,
) -> Result<Vec<StepMatch>, String> {
    if uwe::tools::composed::is_composed(entry) && !settings.is_empty() {
        let mut library = ToolLibrary::new();
        let workflow = uwe::tools::composed::load(entry, &mut library)?;
        let mut matches = Vec::with_capacity(workflow.graph.nodes.len());
        let mut seen = std::collections::BTreeSet::new();
        for node in &workflow.graph.nodes {
            let mut names = vec![node.id.clone()];
            if let Some(found) = library.get(&node.tool, Some(&node.version)) {
                let definition = &found.definition;
                names.push(definition.id.clone());
                names.push(definition.title.clone());
            }
            seen.insert(node.id.clone());
            matches.push(StepMatch {
                step: node.id.clone(),
                names,
                settings: settings.get(&node.id).cloned().unwrap_or_default(),
            });
        }
        for (step, entry) in settings {
            if !seen.contains(step) {
                matches.push(StepMatch {
                    step: step.clone(),
                    names: vec![step.clone()],
                    settings: entry.clone(),
                });
            }
        }
        return Ok(matches);
    }
    Ok((settings.iter())
        .map(|(step, settings)| StepMatch {
            step: step.clone(),
            names: vec![step.clone()],
            settings: settings.clone(),
        })
        .collect())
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
    }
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
    for (number, line) in lines.iter().enumerate().skip(steps + 1) {
        if !line.trim().is_empty() && !line.trim_start().starts_with('#') && indent(line) == 0 {
            break;
        }
        if indent(line) > 0 && opens(line, step) {
            found = Some((number, indent(line)));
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
mod tests {
    use super::*;

    const TEXT: &str = "uwe_version: \"1\"\nname: qc\nsteps:\n  count:\n    tool: count\n    \
                        aruna:\n      resources:\n        cpus: 2\n  sort:\n    tool: sort\n    \
                        aruna:\n      resources:\n        cpus: 0\n      environment:\n        \
                        container: x\n        conda: y\n";

    #[test]
    fn strips_step_settings() {
        let stripped = strip_settings(TEXT);
        let value = stripped.value.as_ref().expect("reads");
        assert!(value["steps"]["count"].get(SETTINGS_KEY).is_none());
        assert!(value["steps"]["sort"].get(SETTINGS_KEY).is_none());
        assert_eq!(stripped.settings.len(), 1);
        assert_eq!(stripped.settings["count"].resources.cpus, Some(2.0));
        let fields: Vec<_> = (stripped.errors())
            .map(|diagnostic| (diagnostic.pointer.field.clone(), diagnostic.pointer.line))
            .collect();
        assert_eq!(
            fields,
            [
                (Some("aruna.environment".into()), Some(11)),
                (Some("aruna.resources.cpus".into()), Some(11)),
            ]
        );
        let reread: Value = serde_json::from_str(&stripped.document).expect("JSON");
        assert_eq!(&reread, value);
    }

    #[test]
    fn matches_tool_steps() {
        let settings = |cpus: f64| {
            ArunaStepSettings::from_value(serde_json::json!({"resources": {"cpus": cpus}}))
                .expect("reads")
        };
        let entry = |step: &str, names: &[&str], cpus: f64| StepMatch {
            step: step.into(),
            names: names.iter().map(|name| (*name).to_owned()).collect(),
            settings: settings(cpus),
        };
        let matches = [
            entry("first", &["first", "reverse", "reverse"], 1.0),
            entry("shout", &["shout", "upper", "UPPER"], 2.0),
        ];
        assert_eq!(settings_for(&matches, "reverse"), Ok(Some(settings(1.0))));
        assert_eq!(settings_for(&matches, "wf:UPPER"), Ok(Some(settings(2.0))));
        assert_eq!(settings_for(&matches, "other"), Ok(None));
        let shared = [
            matches[0].clone(),
            entry("second", &["second", "reverse"], 3.0),
        ];
        assert!(settings_for(&shared, "reverse").is_err());
        let same = [
            matches[0].clone(),
            entry("second", &["second", "reverse"], 1.0),
        ];
        assert_eq!(settings_for(&same, "reverse"), Ok(Some(settings(1.0))));
    }

    #[test]
    fn rejects_shared_network() {
        let open =
            ArunaStepSettings::from_value(serde_json::json!({"execution": {"network": true}}))
                .expect("reads");
        let isolated = ArunaStepSettings::default();
        let matches = [
            StepMatch {
                step: "fetch".into(),
                names: vec!["fetch".into(), "curl".into(), "Curl".into()],
                settings: open,
            },
            StepMatch {
                step: "check".into(),
                names: vec!["check".into(), "curl".into(), "Curl".into()],
                settings: isolated,
            },
        ];
        let err = allowed_network_steps(&matches).unwrap_err();
        assert!(err.contains("shares tool name curl"), "{err}");
    }

    #[test]
    fn finds_step_lines() {
        assert_eq!(step_line(TEXT, "count", None), Some(4));
        assert_eq!(step_line(TEXT, "count", Some("aruna")), Some(6));
        assert_eq!(step_line(TEXT, "sort", Some("tool")), Some(10));
        assert_eq!(step_line(TEXT, "missing", None), None);
        let nested = "\
uwe_version: \"1\"
name: nested_extra
steps:
  run:
    tool: sorter
    parameters:
      extra_args: 1
    extra_args:
      - \"-u\"
";
        assert_eq!(step_line(nested, "run", Some("extra_args")), Some(8));
    }

    #[test]
    fn lowers_extra_args() {
        let dir = tempfile::tempdir().expect("tempdir");
        let container_tool = serde_json::json!({
            "id": "sorter",
            "version": "1",
            "title": "Sorter",
            "source": {"kind": "container", "address": "oci://sorter", "revision": "1"},
            "image": {"name": "alpine:3.20"},
            "command": {
                "base": ["sort"],
                "bindings": {"threads": {"prefix": "--parallel", "position": 1}}
            },
            "inputs": [{
                "name": "lines",
                "kind": "file",
                "binding": {"position": 2}
            }],
            "parameters": {
                "type": "object",
                "properties": {"threads": {"type": "integer", "minimum": 1}}
            },
            "outputs": [{"name": "sorted", "kind": "file", "capture": "stdout"}]
        });
        let plain_tool = serde_json::json!({
            "id": "plain",
            "version": "1",
            "title": "Plain",
            "inputs": [{"name": "lines", "kind": "file"}],
            "outputs": [{"name": "out", "kind": "file"}]
        });
        let catalog = [container_tool, plain_tool];

        let valid = "\
uwe_version: \"1\"
name: sort_run
inputs:
  lines:
    type: file
steps:
  run:
    tool: sorter
    version: \"1\"
    in:
      lines: lines
    parameters:
      threads: 2
    extra_args:
      - \"-u\"
outputs:
  sorted: run/sorted
";
        let lowered = lower_composed(valid, &catalog, dir.path());
        let errors: Vec<_> = lowered
            .diagnostics
            .iter()
            .filter(|item| item.severity == Severity::Error)
            .collect();
        assert!(errors.is_empty(), "{errors:?}");
        let wir = lowered.wir_json.expect("lowers container command tool");
        let task = &wir["graphs"][0]["ops"][0]["kind"]["task"];
        assert_eq!(task["replaces_entrypoint"], serde_json::json!(true));
        assert!(
            task["command"]
                .as_array()
                .is_some_and(|words| words.iter().any(|word| word == "-u")),
            "extra_args must reach task command: {task}"
        );

        let rejected = "\
uwe_version: \"1\"
name: bad_extra
inputs:
  lines:
    type: file
steps:
  run:
    tool: plain
    version: \"1\"
    in:
      lines: lines
    extra_args:
      - \"-u\"
outputs:
  out: run/out
";
        let failed = lower_composed(rejected, &catalog, dir.path());
        assert!(failed.wir_json.is_none());
        let diag = failed
            .diagnostics
            .iter()
            .find(|item| item.severity == Severity::Error)
            .expect("extra_args diagnostic");
        assert_eq!(diag.pointer.node.as_deref(), Some("run"));
        assert_eq!(diag.pointer.field.as_deref(), Some("extra_args"));
        assert_eq!(diag.pointer.line, Some(12));

        let malformed = "\
uwe_version: \"1\"
name: bad_shape
steps:
  run:
    tool: sorter
    version: \"1\"
    extra_args: \"-u\"
";
        let bad_parse = lower_composed(malformed, &catalog, dir.path());
        assert!(bad_parse.wir_json.is_none());
        let parse_diag = bad_parse
            .diagnostics
            .iter()
            .find(|item| item.severity == Severity::Error)
            .expect("malformed extra_args diagnostic");
        assert_eq!(parse_diag.pointer.node.as_deref(), Some("run"));
        assert_eq!(parse_diag.pointer.field.as_deref(), Some("extra_args"));
        assert_eq!(parse_diag.pointer.line, Some(7));
    }

    #[test]
    fn refuses_local_defaults() {
        let folder = tempfile::tempdir().expect("tempdir");
        let make_tool = |id: &str, kind: Value, default_value: Value| {
            serde_json::json!({
                "id": id,
                "version": "1",
                "title": id,
                "source": {"kind": "container", "address": format!("oci://{id}"), "revision": "1"},
                "image": {"name": "alpine:3.20"},
                "command": {"base": ["cat"]},
                "inputs": [{
                    "name": "ref_file",
                    "kind": kind,
                    "default": default_value,
                    "binding": {"position": 1}
                }],
                "outputs": [{"name": "out", "kind": "file", "capture": "stdout"}]
            })
        };
        let make_workflow = |tool_id: &str| {
            format!(
                "uwe_version: \"1\"\nname: check_{tool_id}\nsteps:\n  run:\n    tool: \
                 {tool_id}\n    version: \"1\"\noutputs:\n  out: run/out\n"
            )
        };
        let file_kind = serde_json::json!("file");
        let directory_kind = serde_json::json!("directory");
        let object_kind = serde_json::json!({"value": "object"});
        let catalog = [
            make_tool(
                "rel_tool",
                file_kind.clone(),
                serde_json::json!({"class": "File", "location": "ref.fa"}),
            ),
            make_tool(
                "file_uri_tool",
                file_kind.clone(),
                serde_json::json!({"class": "File", "location": "file:///etc/passwd"}),
            ),
            make_tool(
                "dir_listing_tool",
                directory_kind.clone(),
                serde_json::json!({
                    "class": "Directory",
                    "basename": "refs",
                    "listing": [{"class": "File", "location": "nested/ref.fa"}]
                }),
            ),
            make_tool(
                "aruna_tool",
                file_kind.clone(),
                serde_json::json!({"class": "File", "location": "aruna://bucket/ref.fa"}),
            ),
            make_tool(
                "inline_tool",
                file_kind.clone(),
                serde_json::json!({"class": "File", "basename": "cfg.txt", "contents": "a=1\n"}),
            ),
            make_tool(
                "blank_inline_tool",
                file_kind.clone(),
                serde_json::json!({
                    "class": "File",
                    "location": "_:config",
                    "basename": "cfg.txt",
                    "contents": "a=1\n"
                }),
            ),
            make_tool(
                "blank_dir_tool",
                directory_kind.clone(),
                serde_json::json!({
                    "class": "Directory",
                    "location": "_:refs",
                    "basename": "refs",
                    "listing": [{
                        "class": "File",
                        "location": "_:a",
                        "basename": "a.txt",
                        "contents": "ok\n"
                    }]
                }),
            ),
            make_tool(
                "blank_file_only",
                file_kind,
                serde_json::json!({"class": "File", "location": "_:config", "basename": "cfg.txt"}),
            ),
            make_tool(
                "blank_dir_only",
                directory_kind.clone(),
                serde_json::json!({"class": "Directory", "location": "_:refs", "basename": "refs"}),
            ),
            make_tool(
                "json_object_tool",
                object_kind,
                serde_json::json!({"class": "File", "path": "settings.json"}),
            ),
            make_tool(
                "nested_blank_dir",
                directory_kind.clone(),
                serde_json::json!({
                    "class": "Directory",
                    "basename": "root",
                    "listing": [{
                        "class": "Directory",
                        "location": "_:refs",
                        "listing": [{
                            "class": "File",
                            "location": "_:item.txt",
                            "contents": "ok\n"
                        }]
                    }]
                }),
            ),
            make_tool(
                "bad_blank_child",
                directory_kind,
                serde_json::json!({
                    "class": "Directory",
                    "basename": "root",
                    "listing": [{
                        "class": "Directory",
                        "location": "_:../bad",
                        "listing": []
                    }]
                }),
            ),
        ];

        for rejected in [
            "rel_tool",
            "file_uri_tool",
            "dir_listing_tool",
            "blank_file_only",
            "blank_dir_only",
            "bad_blank_child",
        ] {
            let lowered = lower_composed(&make_workflow(rejected), &catalog, folder.path());
            assert!(
                lowered.wir_json.is_none(),
                "{rejected} must be refused during lowering"
            );
            let diagnostic = lowered
                .diagnostics
                .iter()
                .find(|item| item.severity == Severity::Error)
                .expect("filesystem default error");
            assert_eq!(diagnostic.pointer.node.as_deref(), Some("run"));
            assert_eq!(diagnostic.pointer.field.as_deref(), Some("ref_file"));
            assert!(
                diagnostic.message.contains("step run") && diagnostic.message.contains("ref_file"),
                "{rejected}: {}",
                diagnostic.message
            );
        }

        for accepted in ["aruna_tool", "inline_tool", "json_object_tool"] {
            let lowered = lower_composed(&make_workflow(accepted), &catalog, folder.path());
            let errors: Vec<_> = lowered
                .diagnostics
                .iter()
                .filter(|item| item.severity == Severity::Error)
                .collect();
            assert!(errors.is_empty(), "{accepted}: {errors:?}");
            assert!(
                lowered.wir_json.is_some(),
                "{accepted} should lower cleanly"
            );
        }

        let blank_file_wir =
            lower_composed(&make_workflow("blank_inline_tool"), &catalog, folder.path())
                .wir_json
                .expect("blank-node file literal with contents lowers cleanly");
        let blank_file_default = &blank_file_wir["graphs"][0]["ops"][0]["inputs"][0]["default"];
        assert!(
            blank_file_default.get("location").is_none(),
            "blank-node File literal must strip location: {blank_file_default}"
        );
        assert_eq!(blank_file_default["basename"], "cfg.txt");
        assert_eq!(blank_file_default["contents"], "a=1\n");

        let blank_dir_wir =
            lower_composed(&make_workflow("blank_dir_tool"), &catalog, folder.path())
                .wir_json
                .expect("blank-node dir literal with listing lowers cleanly");
        let blank_dir_default = &blank_dir_wir["graphs"][0]["ops"][0]["inputs"][0]["default"];
        assert!(
            blank_dir_default.get("location").is_none(),
            "blank-node Directory literal must strip location: {blank_dir_default}"
        );
        assert!(
            blank_dir_default["listing"][0].get("location").is_none(),
            "nested blank-node File literal must strip location: {blank_dir_default}"
        );
        assert_eq!(blank_dir_default["listing"][0]["contents"], "ok\n");

        let nested_blank_wir =
            lower_composed(&make_workflow("nested_blank_dir"), &catalog, folder.path())
                .wir_json
                .expect("nested blank-node dir with valid id populates basename");
        let nested_child =
            &nested_blank_wir["graphs"][0]["ops"][0]["inputs"][0]["default"]["listing"][0];
        assert!(nested_child.get("location").is_none());
        assert_eq!(nested_child["basename"], "refs");
        assert!(nested_child["listing"][0].get("location").is_none());
        assert_eq!(nested_child["listing"][0]["basename"], "item.txt");
        assert_eq!(nested_child["listing"][0]["contents"], "ok\n");

        let plain_object_tool = serde_json::json!({
            "id": "object_reader",
            "version": "1",
            "title": "Object Reader",
            "source": {"kind": "container", "address": "oci://reader", "revision": "1"},
            "image": {"name": "alpine:3.20"},
            "command": {"base": ["echo"]},
            "inputs": [{"name": "settings", "kind": {"value": "object"}, "binding": {"position": 1}}],
            "outputs": [{"name": "out", "kind": "file", "capture": "stdout"}]
        });
        let direct_object_workflow = "\
uwe_version: \"1\"
name: data_only_object
inputs:
  cfg:
    type: object
    default:
      class: File
      path: settings.json
steps:
  run:
    tool: object_reader
    version: \"1\"
    in:
      settings: cfg
outputs:
  out: run/out
";
        let scattered_object_workflow = "\
uwe_version: \"1\"
name: scattered_object
inputs:
  cfg:
    type: object
    list: true
    default:
      - class: File
        path: settings.json
steps:
  run:
    tool: object_reader
    version: \"1\"
    in:
      settings: cfg
outputs:
  out: run/out
";
        for object_workflow in [direct_object_workflow, scattered_object_workflow] {
            let lowered = lower_composed(
                object_workflow,
                std::slice::from_ref(&plain_object_tool),
                folder.path(),
            );
            let errors: Vec<_> = lowered
                .diagnostics
                .iter()
                .filter(|item| item.severity == Severity::Error)
                .collect();
            assert!(errors.is_empty(), "{errors:?}");
            let wir = lowered
                .wir_json
                .expect("data-only object default must lower cleanly");
            assert!(!wir["graphs"][0]["inputs"][0]["default"].is_null());
        }
    }
}
