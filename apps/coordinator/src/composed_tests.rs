//! Tests step settings, tool step matching and the lowering of composed workflows to wir.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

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
    let open = ArunaStepSettings::from_value(serde_json::json!({"execution": {"network": true}}))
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
    let fed = "steps:\n  count:\n    in:\n      sort: count\n  sort:\n    tool: sort\n";
    assert_eq!(step_line(fed, "sort", None), Some(5));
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
    // Two steps may use one such tool with other settings, so its own names do not count.
    assert_eq!(lowered.step_names["run"], ["run"]);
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

    let blank_dir_wir = lower_composed(&make_workflow("blank_dir_tool"), &catalog, folder.path())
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

#[test]
fn refuses_lowered_conflicts() {
    let dir = tempfile::tempdir().expect("tempdir");
    let tools_dir = dir.path().join("tools");
    std::fs::create_dir_all(&tools_dir).expect("makes folder");
    let tool_path = tools_dir.join("shout.nf");
    let script = "\
process SHOUT {
    container 'debian:stable-slim'
    input:
    path text
    output:
    path 'upper.txt', emit: out
    script:
    \"tr a-z A-Z < $text > upper.txt\"
}
";
    std::fs::write(&tool_path, script).expect("writes tool");
    let mut tools = uwe::tools::extract(&tool_path).expect("extracts");
    if let Some(source) = tools[0].source.as_mut() {
        source.address = "tools/shout.nf".into();
    }
    let catalog = [serde_json::to_value(&tools[0]).expect("json")];
    let workflow = "\
uwe_version: \"1\"
name: shared_nf
inputs:
  text:
    type: file
steps:
  first:
    tool: shout
    in:
      text: text
    aruna:
      resources:
        cpus: 2
      execution:
        network: true
  second:
    tool: shout
    in:
      text: first/out
outputs:
  result: second/out
";
    let lowering = lower_composed(workflow, &catalog, dir.path());
    let wir = lowering.wir_json.expect("lowers");
    let run_dir = tempfile::tempdir().expect("tempdir");
    let wir_path = run_dir.path().join("workflow.wir.json");
    std::fs::write(&wir_path, wir.to_string()).expect("writes wir");
    for file in &lowering.files {
        let path = run_dir.path().join(&file.path);
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent).expect("makes folder");
        }
        std::fs::write(&path, &file.content).expect("writes wrapper");
    }

    let matches =
        step_matches(&wir_path, &lowering.step_settings, &lowering.step_names).expect("matches");
    let conflict = settings_for(&matches, "SHOUT").unwrap_err();
    assert!(conflict.contains("distinct tools"), "{conflict}");
    let network = allowed_network_steps(&matches).unwrap_err();
    assert!(network.contains("shares tool name"), "{network}");
    assert!(
        step_matches(&wir_path, &BTreeMap::new(), &lowering.step_names)
            .expect("empty")
            .is_empty()
    );
}
