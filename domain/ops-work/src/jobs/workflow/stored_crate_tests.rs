//! Tests the run RO-Crate in temporary Craqle and SHACL stores: round trip and built-in profile.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::pure_tests::{entity_id, execution_record};
use super::*;
use serde_json::Value;
use ulid::Ulid;

#[test]
fn crate_survives_roundtrip() {
    // Storage must retain exact profile and workflow-run terms.
    let (record, spec) = execution_record();
    let document_id = Ulid::from_bytes(record.job_id.to_bytes());
    let root_id = format!("https://w3id.org/aruna/{document_id}");
    let jsonld = build_crate_jsonld(
        &record,
        &spec,
        (record.created_by.realm_id, Some(document_id)),
        &BTreeMap::new(),
        None,
    );
    let directory = tempfile::tempdir().unwrap();
    let node = craqle::CraqleNode::open(directory.path()).unwrap();
    let graph_id = craqle::GraphId::new(&root_id);
    node.apply_rocrate_document_checked_with_policy(
        &craqle::AllowAllAuthorizer,
        graph_id.clone(),
        &jsonld,
        craqle::GraphPolicy::default(),
    )
    .unwrap();

    let exported = node
        .export_rocrate(&craqle::AllowAllAuthorizer, &graph_id)
        .unwrap();
    let value: Value = serde_json::from_str(&exported).unwrap();
    let graph = value["@graph"].as_array().unwrap();
    let by_id = |id: &str| {
        graph
            .iter()
            .find(|entity| entity["@id"] == id)
            .expect("entity")
    };
    let has_type = |entity: &Value, expected: &str| match &entity["@type"] {
        Value::String(value) => value == expected,
        Value::Array(values) => values.iter().any(|value| value == expected),
        _ => false,
    };
    let root = by_id(&root_id);
    assert_eq!(entity_id(&root["conformsTo"]), Some(CRATE_PROFILE_IRI));
    let action = graph
        .iter()
        .find(|entity| has_type(entity, "CreateAction"))
        .expect("action");
    assert_eq!(
        action["description"],
        "/usr/bin/python /work/script.py --label 'sample one'"
    );
    assert_eq!(
        entity_id(&action["additionalProperty"]),
        Some("#workspace-bucket")
    );
    let container = by_id(entity_id(&action["containerImage"]).unwrap());
    assert!(has_type(
        container,
        "https://w3id.org/ro/terms/workflow-run#ContainerImage"
    ));
    assert_eq!(container["registry"], "docker.io");
    assert_eq!(container["sha256"], "a".repeat(64));
    let profile = by_id(CRATE_PROFILE_IRI);
    assert!(has_type(profile, "http://www.w3.org/ns/dx/prof/Profile"));
    assert!(graph.iter().any(|entity| {
        entity["propertyID"] == WORKSPACE_PROPERTY && entity["value"] == "workspace-sample-one"
    }));
}

fn device_id() -> String {
    iroh::SecretKey::from_bytes(&[8; 32]).public().to_string()
}

#[test]
fn names_input_device() {
    // An input published from a device points at one entity naming only that device.
    let (record, spec) = execution_record();
    let devices = BTreeMap::from([("inputs/in.txt".to_string(), device_id())]);
    let document_id = Ulid::from_bytes(record.job_id.to_bytes());
    let jsonld: Value = serde_json::from_str(&build_crate_jsonld(
        &record,
        &spec,
        (record.created_by.realm_id, Some(document_id)),
        &devices,
        None,
    ))
    .unwrap();
    let graph = jsonld["@graph"].as_array().unwrap();
    let input = graph
        .iter()
        .find(|entity| entity["name"] == "Input sample")
        .expect("the input file is described");
    let device = format!("#device-{}", device_id());
    assert_eq!(entity_id(&input["isBasedOn"]), Some(device.as_str()));
    let entity = graph
        .iter()
        .find(|entity| entity["@id"] == device.as_str())
        .expect("the device is a contextual entity");
    assert_eq!(entity["@type"], "IndividualProduct");
    assert_eq!(entity["identifier"], device_id().as_str());
    // An input from no device names none.
    let plain = build_crate_jsonld(
        &record,
        &spec,
        (record.created_by.realm_id, Some(document_id)),
        &BTreeMap::new(),
        None,
    );
    assert!(!plain.contains("IndividualProduct"));
}

fn launch() -> LaunchRecord {
    LaunchRecord {
        node_id: iroh::SecretKey::from_bytes(&[9; 32]).public(),
        executor_kind: "kubernetes".to_string(),
        backend: "default".to_string(),
        location: "giessen".to_string(),
        resources: aruna_core::compute::GrantedResources {
            nano_cpus: Some(1_500_000_000),
            ram_bytes: Some(9 << 30),
            disk_bytes: None,
            workspace_bytes: Some(10 << 30),
            walltime_ms: Some(86_400_000),
        },
        workdir: Some("/work".to_string()),
        env: BTreeMap::from([
            ("API_TOKEN".to_string(), "hidden".to_string()),
            ("THREADS".to_string(), "8".to_string()),
        ]),
        started_at_ms: Some(1),
    }
}

#[test]
fn names_execution_site() {
    // The executing node, its site, the granted limits and the environment are recorded.
    let (record, spec) = execution_record();
    let document_id = Ulid::from_bytes(record.job_id.to_bytes());
    let launch = launch();
    let jsonld: Value = serde_json::from_str(&build_crate_jsonld(
        &record,
        &spec,
        (record.created_by.realm_id, Some(document_id)),
        &BTreeMap::new(),
        Some(&launch),
    ))
    .unwrap();
    let graph = jsonld["@graph"].as_array().unwrap();
    let find = |id: &str| graph.iter().find(|entity| entity["@id"] == id).unwrap();
    let action = graph
        .iter()
        .find(|entity| entity["@type"] == "CreateAction")
        .unwrap();
    assert_eq!(entity_id(&action["location"]), Some(SITE_ID));
    let site = find(SITE_ID);
    assert_eq!(site["name"], "giessen");
    assert_eq!(site["identifier"], launch.node_id.to_string());
    assert_eq!(site["additionalType"], "kubernetes");
    assert_eq!(find("#cpu-cores")["value"], "1.5");
    assert_eq!(find("#ram-bytes")["value"], (9u64 << 30).to_string());
    assert_eq!(find("#working-directory")["value"], "/work");
    assert!(graph.iter().all(|entity| entity["@id"] != "#disk-bytes"));
    let properties: Vec<_> = action["additionalProperty"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(entity_id)
        .collect();
    assert!(properties.contains(&"#workspace-bucket"));
    assert!(properties.contains(&"#walltime-ms"));
    assert_eq!(find("#env-API%5FTOKEN")["value"], "hidden");
    assert_eq!(find("#env-THREADS")["value"], "8");
    assert_eq!(action["environment"].as_array().unwrap().len(), 2);
}

#[test]
fn meets_builtin_profile() {
    // The built-in shapes must accept what this generator writes.
    use aruna_core::profile_shapes::ProfileShapes;
    use aruna_ops_data::metadata::builtin::{BUILTIN_REVISION, builtin_shapes};
    use aruna_rdf_graph::shacl::ProfileShaclEngine;

    let (record, spec) = execution_record();
    // An input from a device carries its provenance entity, which the shapes must accept.
    let devices = BTreeMap::from([("inputs/in.txt".to_string(), device_id())]);
    let document_id = Ulid::from_bytes(record.job_id.to_bytes());
    let jsonld = build_crate_jsonld(
        &record,
        &spec,
        (record.created_by.realm_id, Some(document_id)),
        &devices,
        Some(&launch()),
    );
    let directory = tempfile::tempdir().unwrap();
    let engine = ProfileShaclEngine::open(directory.path(), Default::default()).unwrap();
    let report = engine
        .evaluate(
            &ProfileShapes {
                graph_iri: format!("{CRATE_PROFILE_IRI}#shapes/{BUILTIN_REVISION}"),
                sources: builtin_shapes(CRATE_PROFILE_IRI)
                    .unwrap()
                    .iter()
                    .map(|shapes| shapes.to_string())
                    .collect(),
            },
            &jsonld,
        )
        .unwrap();
    let blocking: Vec<_> = report
        .results
        .iter()
        .filter(|result| !result.severity.0.contains("Warning"))
        .collect();
    assert!(blocking.is_empty(), "{blocking:#?}");
    assert!(report.structural.is_empty(), "{:#?}", report.structural);
}
