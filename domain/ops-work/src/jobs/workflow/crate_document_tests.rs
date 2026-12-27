//! Tests the run RO-Crate content: profiles, provenance, captured inputs and run status.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::*;
use aruna_core::metadata::{
    MetadataError, ProfileValidationCompleteness, ProfileValidationFinding,
    ProfileValidationSeverity,
};
use aruna_ops_data::metadata::create_document::CreateDocumentError;

fn profile_rejection(code: &str) -> MetadataWriteError {
    MetadataWriteError::Create(CreateDocumentError::MetadataError(
        MetadataError::ProfileValidation(vec![ProfileValidationFinding {
            code: code.to_string(),
            severity: ProfileValidationSeverity::Violation,
            focus_node: None,
            path: None,
            rule: "http://purl.org/dc/terms/conformsTo".to_string(),
            message: String::new(),
            profile_revision: None,
            completeness: ProfileValidationCompleteness::Complete,
        }]),
    ))
}

#[test]
fn profile_rejections_settle() {
    // A Profile verdict is permanent; only an unavailable evaluator retries.
    assert!(!is_transient(&profile_rejection("profile_not_registered")));
    assert!(is_transient(&profile_rejection("validator_unavailable")));
}

use aruna_core::structs::execution::job::input::{CapturedInput, InputMode, InputSelection};
use aruna_core::structs::execution::job::local::{AttemptIntent, OutputObject};
use aruna_core::structs::identity::realm::RealmId;
use aruna_core::user::id::UserId;
use serde_json::Value;

pub(super) fn execution_record() -> (JobRecord, ExecutionSpec) {
    // Succeeded run with one S3 input and one produced output.
    let realm = RealmId([1; 32]);
    let user = UserId::new(Ulid::from_bytes([2; 16]), realm);
    let node = iroh::SecretKey::from_bytes(&[3; 32]).public();
    let spec = ExecutionSpec {
        group_id: Ulid::from_bytes([4; 16]),
        name: Some("Variant calling".to_string()),
        description: Some("Call variants for sample one".to_string()),
        tags: Default::default(),
        image: "docker.io/aruna/tool:2.0".to_string(),
        entrypoint: Some(vec!["/usr/bin/python".to_string()]),
        command: vec![
            "/work/script.py".to_string(),
            "--label".to_string(),
            "sample one".to_string(),
        ],
        workdir: None,
        env: Default::default(),
        resources: Default::default(),
        executor_constraint: None,
        backend: None,
        inputs: vec![InputSelection {
            source: InputSource::S3 {
                bucket: "src".to_string(),
                key: "in.txt".to_string(),
                version_id: None,
            },
            source_node_id: None,
            dest_key: "inputs/in.txt".to_string(),
            mode: InputMode::Snapshot,
            container_path: None,
            name: Some("Input sample".to_string()),
            description: None,
        }],
        file_outputs: Vec::new(),
        workspace_outputs: Vec::new(),
        output_prefixes: Vec::new(),
        collision_policy: Default::default(),
        target_node_id: None,
        table_job: None,
    };
    let job_id = JobId::from_bytes([5; 16]);
    let mut record = JobRecord::new(
        job_id,
        JobPayload::Execution(spec.clone()),
        user,
        node,
        1_000,
        1_000,
        None,
    );
    record.state = JobState::Succeeded;
    record.started_at_ms = Some(2_000);
    record.finished_at_ms = Some(3_000);
    record.attempt_intent = Some(AttemptIntent {
        attempt_no: 2,
        external_name: "aruna-task-a2".to_string(),
        executor_kind: "kubernetes".to_string(),
        pinned_image: format!("docker.io/aruna/tool@sha256:{}", "a".repeat(64)),
        attempt_epoch: 7,
        backend: "kubernetes".to_string(),
        config_generation: 0,
        home_digest: aruna_core::compute::identity::home_digest("kubernetes", None),
    });
    record.workspace_bucket = Some("workspace-sample-one".to_string());
    record.result = Some(JobResultPayload::Execution {
        exit_code: Some(0),
        workspace_bucket: Some("workspace-sample-one".to_string()),
        outputs: vec![OutputObject {
            node_id: node,
            bucket: "src".to_string(),
            key: "out.txt".to_string(),
            version_id: Ulid::from_bytes([11; 16]),
            execution_id: Ulid::from_bytes([12; 16]),
            container_path: "/work/out.txt".to_string(),
            size: 7,
            digest: None,
        }],
        stdout: String::new(),
        stderr: String::new(),
        output_digest: None,
    });
    (record, spec)
}

fn parse(record: &JobRecord, spec: &ExecutionSpec) -> serde_json::Value {
    let doc = Ulid::from_bytes(record.job_id.to_bytes());
    serde_json::from_str(&build_crate_jsonld(
        record,
        spec,
        (record.created_by.realm_id, Some(doc)),
        &BTreeMap::new(),
        None,
    ))
    .unwrap()
}

pub(super) fn entity_id(value: &Value) -> Option<&str> {
    value
        .as_str()
        .or_else(|| value.get("@id").and_then(Value::as_str))
}

#[test]
fn crate_declares_profiles() {
    // The descriptor declares 1.2; the root declares the exact run profile.
    let (record, spec) = execution_record();
    let value = parse(&record, &spec);
    assert_eq!(value["@context"][0], CRATE_CONTEXT);
    assert_eq!(value["@context"][1], WORKFLOW_RUN_CONTEXT);
    assert_eq!(
        value["@context"][2]["containerImage"],
        "https://w3id.org/ro/terms/workflow-run#containerImage"
    );
    let graph = value["@graph"].as_array().unwrap();
    let by_id = |id: &str| graph.iter().find(|e| e["@id"] == id).expect("entity");
    let descriptor = by_id("ro-crate-metadata.json");
    assert_eq!(descriptor["conformsTo"]["@id"], CRATE_PROFILE);
    let root_id = descriptor["about"]["@id"].as_str().unwrap().to_string();
    let root = by_id(&root_id);
    assert_eq!(root["conformsTo"]["@id"], CRATE_PROFILE_IRI);
    let profile = by_id(CRATE_PROFILE_IRI);
    assert_eq!(profile["@type"][0], "CreativeWork");
    assert_eq!(profile["@type"][1], "http://www.w3.org/ns/dx/prof/Profile");
    assert_eq!(profile["name"], "Process Run Crate");
    assert!(!graph.iter().any(|entity| entity["@id"] == CRATE_PROFILE));
    assert_eq!(root["mentions"]["@id"], format!("#run-{}", record.job_id));
}

#[test]
fn action_wires_provenance() {
    let (record, spec) = execution_record();
    let value = parse(&record, &spec);
    let graph = value["@graph"].as_array().unwrap();
    let by_id = |id: &str| graph.iter().find(|e| e["@id"] == id).expect("entity");
    let action = by_id(&format!("#run-{}", record.job_id));
    assert_eq!(action["@type"], "CreateAction");
    assert_eq!(action["name"], "Variant calling");
    assert_eq!(
        action["description"],
        "/usr/bin/python /work/script.py --label 'sample one'"
    );
    assert!(action.get("command").is_none());
    let instrument = action["instrument"]["@id"].as_str().unwrap();
    assert_eq!(instrument, format!("#software-{}", record.job_id));
    let software = by_id(instrument);
    assert_eq!(software["@type"], "SoftwareApplication");
    assert_eq!(software["name"], "tool");
    assert_eq!(
        software["identifier"],
        format!("docker.io/aruna/tool@sha256:{}", "a".repeat(64))
    );
    assert_eq!(software["softwareVersion"], "2.0");
    let container = by_id(action["containerImage"]["@id"].as_str().unwrap());
    assert_eq!(
        container["@type"],
        "https://w3id.org/ro/terms/workflow-run#ContainerImage"
    );
    assert_eq!(container["registry"], "docker.io");
    assert_eq!(container["name"], "aruna/tool");
    assert_eq!(container["tag"], "2.0");
    assert_eq!(container["sha256"], "a".repeat(64));
    assert_eq!(container["url"], "https://hub.docker.com/r/aruna/tool");
    assert_eq!(
        image_url("ghcr.io", "astral-sh/uv").as_deref(),
        Some("https://ghcr.io/astral-sh/uv")
    );
    assert_eq!(action["object"][0]["@id"], "s3://src/in.txt");
    assert_eq!(action["result"][0]["@id"], "s3://src/out.txt");
    assert_eq!(
        action["actionStatus"]["@id"],
        "http://schema.org/CompletedActionStatus"
    );
    assert!(action["startTime"].is_string());
    assert!(action["endTime"].is_string());
    let agent = by_id(action["agent"]["@id"].as_str().unwrap());
    assert_eq!(agent["@type"], "Person");
    let input = by_id("s3://src/in.txt");
    assert_eq!(input["name"], "Input sample");
    let output = by_id("s3://src/out.txt");
    assert_eq!(output["name"], "out.txt");
    assert_eq!(output["contentSize"], "7");
    assert_eq!(output["encodingFormat"], "text/plain; charset=utf-8");
    let workspace = by_id("#workspace-bucket");
    assert_eq!(action["additionalProperty"][0]["@id"], "#workspace-bucket");
    assert_eq!(workspace["propertyID"], WORKSPACE_PROPERTY);
    assert_eq!(workspace["value"], "workspace-sample-one");
    let descriptor = by_id("ro-crate-metadata.json");
    let root = by_id(descriptor["about"]["@id"].as_str().unwrap());
    assert_eq!(root["name"], "Variant calling");
    assert_eq!(root["description"], "Call variants for sample one");
}

#[test]
fn names_source_group() {
    // An input from another group's public bucket names that group and its open access.
    let (mut record, spec) = execution_record();
    let group = Ulid::from_bytes([21; 16]);
    record.captured_inputs.push(CapturedInput {
        destination_key: "inputs/in.txt".to_string(),
        source_node_id: record.owner_node_id,
        version_id: Ulid::from_bytes([13; 16]),
        content: aruna_core::structs::execution::job::input::InputContent::Blake3([9; 32]),
        bytes: 3,
        policies: Vec::new(),
        source_group_id: group,
        public: true,
        link: Some(VersionedObjectArn {
            realm_id: record.created_by.realm_id,
            node_id: record.owner_node_id,
            bucket: "work".to_string(),
            key: "db/bakta.db".to_string(),
            version: Ulid::from_bytes([14; 16]),
        }),
        source_pin: None,
        database: None,
        releases: Vec::new(),
        releases_complete: true,
        grant: None,
        served_by: None,
    });
    let value = parse(&record, &spec);
    let graph = value["@graph"].as_array().unwrap();
    let input = graph
        .iter()
        .find(|entity| entity["name"] == "Input sample")
        .expect("input entity");
    let organization = format!("#group-{group}");
    assert_eq!(input["sourceOrganization"]["@id"], organization.as_str());
    assert_eq!(input["conditionsOfAccess"], "public");
    let entity = graph
        .iter()
        .find(|entity| entity["@id"] == organization.as_str())
        .expect("group entity");
    assert_eq!(entity["@type"], "Organization");
    assert_eq!(entity["identifier"], group.to_string());
    let link = graph
        .iter()
        .find(|entity| entity["@id"] == input["additionalProperty"]["@id"])
        .expect("link property");
    assert_eq!(link["propertyID"], LINK_PROPERTY);
    assert!(
        link["value"]
            .as_str()
            .is_some_and(|value| value.contains("work"))
    );
}

#[test]
fn names_captured_context() {
    // Admission's capture names a public source's pin, the bucket's metadata then and the
    // releases that pin the input; unchecked membership is marked on the file.
    use aruna_core::structs::identity::identifier::{Identifier, IdentifierTarget};
    use aruna_core::structs::storage::bucket_metadata::{CapturedDatabase, ReleaseRef};
    use aruna_core::structs::storage::dataset_description::DatasetDescription;
    use aruna_core::structs::storage::origin::{OriginVersion, SourcePin};
    let (mut record, spec) = execution_record();
    let doi = Identifier {
        name: "DOI".to_string(),
        value: "10.5281/zenodo.1".to_string(),
        url: "https://doi.org/10.5281/zenodo.1".to_string(),
        target: IdentifierTarget::Key,
    };
    let crate_version = OriginVersion::Node(VersionedObjectArn {
        realm_id: record.created_by.realm_id,
        node_id: record.owner_node_id,
        bucket: "bakta-db".to_string(),
        key: "db/release.json".to_string(),
        version: Ulid::from_bytes([15; 16]),
    });
    let captured = |releases_complete| CapturedInput {
        destination_key: "inputs/in.txt".to_string(),
        source_node_id: record.owner_node_id,
        version_id: Ulid::from_bytes([13; 16]),
        content: InputContent::Reference {
            etag: Some("\"abc\"".to_string()),
            range_bound: true,
        },
        bytes: 3,
        policies: Vec::new(),
        source_group_id: Ulid::from_bytes([21; 16]),
        public: false,
        link: None,
        source_pin: Some(SourcePin {
            url: Some("https://example.org/db/in.txt".to_string()),
            path: "db/in.txt".to_string(),
            source_version: Some("v6".to_string()),
        }),
        served_by: None,
        database: Some(CapturedDatabase {
            database: true,
            described: DatasetDescription {
                title: Some("Bakta".to_string()),
                version: Some("6.0".to_string()),
                identifiers: vec![doi.clone()],
                ..DatasetDescription::default()
            },
            dataset: Some(Ulid::from_bytes([16; 16])),
            ..CapturedDatabase::default()
        }),
        releases: vec![ReleaseRef {
            crate_version: crate_version.clone(),
            label: "6.0".to_string(),
            upstream: vec![doi.clone()],
        }],
        releases_complete,
        grant: None,
    };
    record.captured_inputs.push(captured(true));
    let value = parse(&record, &spec);
    let graph = value["@graph"].as_array().unwrap();
    let find = |id: &serde_json::Value| graph.iter().find(|entity| entity["@id"] == *id);
    let input = graph
        .iter()
        .find(|entity| entity["name"] == "Input sample")
        .expect("input entity");
    let properties = input["additionalProperty"]
        .as_array()
        .expect("pin properties");
    let values: Vec<_> = (properties.iter())
        .map(|property| find(&property["@id"]).unwrap()["value"].clone())
        .collect();
    assert_eq!(values, [json!("db/in.txt"), json!("v6"), json!("\"abc\"")]);
    // The source that delivered the bytes is named beside the pin, a public one only.
    let mut served = captured(true);
    served.served_by = Some(SourcePin {
        url: Some("https://mirror.example.org/db/in.txt".to_string()),
        path: "db/in.txt".to_string(),
        source_version: None,
    });
    let mut private = captured(true);
    private.served_by = Some(SourcePin {
        url: None,
        path: "secret/in.txt".to_string(),
        source_version: None,
    });
    let mut named = record.clone();
    named.captured_inputs = vec![served];
    let rendered = parse(&named, &spec).to_string();
    assert!(rendered.contains("https://mirror.example.org/db/in.txt"));
    named.captured_inputs = vec![private];
    let rendered = parse(&named, &spec).to_string();
    assert!(rendered.contains("db/in.txt") && !rendered.contains("secret/in.txt"));
    let part_of = input["isPartOf"].as_array().expect("part of");
    let database = find(&part_of[0]["@id"]).expect("metadata snapshot");
    let dataset = MetadataRegistryRecord::graph_iri_for(Ulid::from_bytes([16; 16]));
    assert_eq!(database["isBasedOn"]["@id"], dataset.as_str());
    assert_eq!(database["name"], "Bakta (at admission)");
    assert_eq!(database["version"], "6.0");
    assert_eq!(database["identifier"][0], doi.url.as_str());
    let release = find(&part_of[1]["@id"]).expect("release");
    assert_eq!(release["@id"], crate_version.to_id().as_str());
    assert_eq!(release["version"], "6.0");
    assert_eq!(release["isBasedOn"][0]["@id"], doi.url.as_str());
    // The metadata snapshot and the release must reach the root, or the crate is refused.
    let checked = craqle::validate_rocrate_jsonld(&value.to_string());
    assert!(checked.is_ok(), "{checked:?}");

    // Membership that was not checked everywhere is marked; a private source stays unnamed.
    let mut unchecked = captured(false);
    (unchecked.source_pin.as_mut().unwrap()).url = None;
    record.captured_inputs = vec![unchecked];
    let value = parse(&record, &spec);
    let graph = value["@graph"].as_array().unwrap();
    let input = graph
        .iter()
        .find(|entity| entity["name"] == "Input sample")
        .expect("input entity");
    let marker = graph
        .iter()
        .find(|entity| entity["@id"] == input["additionalProperty"]["@id"])
        .expect("membership marker");
    assert_eq!(marker["propertyID"], RELEASE_MEMBERSHIP);
    assert_eq!(marker["value"], "incomplete");
    assert!(!value.to_string().contains("db/in.txt"));
}

#[test]
fn references_stay_apart() {
    // Two references with one bucket and key on two nodes are two files, each with its
    // own source version.
    use aruna_core::structs::storage::origin::SourcePin;
    let (mut record, mut spec) = execution_record();
    let mut second = spec.inputs[0].clone();
    second.dest_key = "inputs/in2.txt".to_string();
    second.name = Some("Second sample".to_string());
    spec.inputs.push(second);
    let other_node = iroh::SecretKey::from_bytes(&[33; 32]).public();
    for (destination, node, seed, source_version) in [
        ("inputs/in.txt", record.owner_node_id, 13, "v1"),
        ("inputs/in2.txt", other_node, 14, "v2"),
    ] {
        record.captured_inputs.push(CapturedInput {
            destination_key: destination.to_string(),
            source_node_id: node,
            version_id: Ulid::from_bytes([seed; 16]),
            content: InputContent::Reference {
                etag: Some(format!("\"{source_version}\"")),
                range_bound: true,
            },
            bytes: 3,
            policies: Vec::new(),
            source_group_id: Ulid::from_bytes([21; 16]),
            public: false,
            link: None,
            source_pin: Some(SourcePin {
                url: Some("https://example.org/in.txt".to_string()),
                path: "in.txt".to_string(),
                source_version: Some(source_version.to_string()),
            }),
            database: None,
            releases: Vec::new(),
            releases_complete: true,
            grant: None,
            served_by: None,
        });
    }
    let value = parse(&record, &spec);
    let graph = value["@graph"].as_array().unwrap();
    let version_of = |name: &str| {
        let file = graph
            .iter()
            .find(|entity| entity["name"] == name)
            .expect("input entity");
        let property = (file["additionalProperty"].as_array().unwrap().iter())
            .map(|property| graph.iter().find(|entity| entity["@id"] == property["@id"]))
            .find(|entity| entity.is_some_and(|entity| entity["name"] == "Source version"))
            .flatten()
            .expect("source version");
        (file["@id"].clone(), property["value"].clone())
    };
    let (first_id, first) = version_of("Input sample");
    let (second_id, second) = version_of("Second sample");
    assert_ne!(first_id, second_id);
    assert_eq!((first, second), (json!("v1"), json!("v2")));
}

#[test]
fn snapshots_stay_apart() {
    // Two captures of one dataset with different descriptions stay two snapshots of it.
    use aruna_core::structs::storage::bucket_metadata::CapturedDatabase;
    use aruna_core::structs::storage::dataset_description::DatasetDescription;
    let (mut record, mut spec) = execution_record();
    let mut second = spec.inputs[0].clone();
    second.dest_key = "inputs/in2.txt".to_string();
    second.name = Some("Second sample".to_string());
    spec.inputs.push(second);
    let dataset = Ulid::from_bytes([16; 16]);
    for (destination, seed, title) in [
        ("inputs/in.txt", 13, "Bakta 5"),
        ("inputs/in2.txt", 14, "Bakta 6"),
    ] {
        record.captured_inputs.push(CapturedInput {
            destination_key: destination.to_string(),
            source_node_id: record.owner_node_id,
            version_id: Ulid::from_bytes([seed; 16]),
            content: InputContent::Blake3([seed; 32]),
            bytes: 3,
            policies: Vec::new(),
            source_group_id: Ulid::from_bytes([21; 16]),
            public: false,
            link: None,
            source_pin: None,
            served_by: None,
            database: Some(CapturedDatabase {
                database: true,
                described: DatasetDescription {
                    title: Some(title.to_string()),
                    ..DatasetDescription::default()
                },
                dataset: Some(dataset),
                ..CapturedDatabase::default()
            }),
            releases: Vec::new(),
            releases_complete: true,
            grant: None,
        });
    }
    let value = parse(&record, &spec);
    let graph = value["@graph"].as_array().unwrap();
    let snapshot_of = |name: &str| {
        let file = graph
            .iter()
            .find(|entity| entity["name"] == name)
            .expect("input entity");
        let id = &file["isPartOf"][0]["@id"];
        graph
            .iter()
            .find(|entity| entity["@id"] == *id)
            .expect("snapshot")
            .clone()
    };
    let (first, second) = (snapshot_of("Input sample"), snapshot_of("Second sample"));
    assert_ne!(first["@id"], second["@id"]);
    assert_eq!(first["name"], "Bakta 5 (at admission)");
    assert_eq!(second["name"], "Bakta 6 (at admission)");
    let source = MetadataRegistryRecord::graph_iri_for(dataset);
    assert_eq!(first["isBasedOn"]["@id"], source.as_str());
    assert_eq!(second["isBasedOn"]["@id"], source.as_str());
}

#[test]
fn hides_pin_credentials() {
    // Credentials in a connector endpoint never reach a pin or the run crate.
    use aruna_core::structs::execution::source_connector::SourceConnectorKind;
    use aruna_core::structs::execution::staging::PortableSourceDescriptor;
    use aruna_core::structs::storage::origin::SourcePin;
    let endpoint = "https://reader:hunter2@data.example.org/api?token=t0ken&sig=s1g";
    let mut descriptor = PortableSourceDescriptor {
        kind: SourceConnectorKind::S3,
        public_config: std::collections::HashMap::from([
            ("endpoint".to_string(), endpoint.to_string()),
            ("skip_signature".to_string(), "true".to_string()),
        ]),
        source_path: "in.txt".to_string(),
        version_selector: None,
        namespace: None,
        capabilities: Vec::new(),
        origin_node_id: None,
        root: None,
    };
    let source_pin = Some(SourcePin::of(&descriptor));
    descriptor.kind = SourceConnectorKind::Http;
    let served_by = Some(SourcePin::served(&descriptor));
    let (mut record, spec) = execution_record();
    record.captured_inputs.push(CapturedInput {
        destination_key: "inputs/in.txt".to_string(),
        source_node_id: record.owner_node_id,
        version_id: Ulid::from_bytes([13; 16]),
        content: aruna_core::structs::execution::job::input::InputContent::Blake3([9; 32]),
        bytes: 3,
        policies: Vec::new(),
        source_group_id: Default::default(),
        public: false,
        link: None,
        source_pin,
        database: None,
        releases: Vec::new(),
        releases_complete: false,
        grant: None,
        served_by,
    });
    let rendered = parse(&record, &spec).to_string();
    assert!(rendered.contains("https://data.example.org/api/in.txt"));
    assert!(rendered.contains("\"https://data.example.org\""));
    for secret in ["reader", "hunter2", "t0ken", "s1g", "token"] {
        assert!(!rendered.contains(secret), "{secret} leaked: {rendered}");
    }
}

#[test]
fn names_by_content() {
    // Known digests become content addresses; the same content twice keeps one address,
    // and each entity keeps its own exact version as a second `contentUrl`.
    let (mut record, spec) = execution_record();
    record.captured_inputs.push(CapturedInput {
        destination_key: "inputs/in.txt".to_string(),
        source_node_id: record.owner_node_id,
        version_id: Ulid::from_bytes([13; 16]),
        content: aruna_core::structs::execution::job::input::InputContent::Blake3([9; 32]),
        bytes: 3,
        policies: Vec::new(),
        source_group_id: Default::default(),
        public: false,
        link: None,
        source_pin: None,
        database: None,
        releases: Vec::new(),
        releases_complete: false,
        grant: None,
        served_by: None,
    });
    if let Some(JobResultPayload::Execution { outputs, .. }) = &mut record.result {
        outputs[0].digest = Some(hex::encode([9; 32]));
    }
    let value = parse(&record, &spec);
    let graph = value["@graph"].as_array().unwrap();
    let by_url = |url: &str| {
        graph
            .iter()
            .find(|entity| entity["contentUrl"][0] == url)
            .expect("entity")
    };
    let arn = |version: u8| {
        VersionedObjectArn::new(
            record.created_by.realm_id,
            record.owner_node_id,
            "src",
            if version == 13 { "in.txt" } else { "out.txt" },
            Ulid::from_bytes([version; 16]),
        )
        .unwrap()
        .to_w3id()
    };
    let content = aruna_core::structs::storage::data::identity::content_id([9; 32]);
    let input = by_url("s3://src/in.txt");
    assert_eq!(input["@id"], content);
    assert_eq!(input["contentSize"], "3");
    let output = by_url("s3://src/out.txt");
    assert_eq!(output["@id"], "s3://src/out.txt");
    assert_eq!(input["contentUrl"][1], arn(13));
    assert_eq!(output["contentUrl"][1], arn(11));
    let action = graph.iter().find(|e| e["@type"] == "CreateAction").unwrap();
    assert_eq!(action["object"][0]["@id"], content);
    assert!(craqle::validate_rocrate_jsonld(&value.to_string()).is_ok());
}

#[test]
fn same_bytes_versioned() {
    // A second input with the same bytes, here reached through a link, is named by its
    // exact version, never by a bucket path another crate could use for other data.
    let (mut record, mut spec) = execution_record();
    let mut second = spec.inputs[0].clone();
    second.dest_key = "inputs/linked.txt".to_string();
    second.name = Some("Linked sample".to_string());
    spec.inputs.push(second);
    let link = VersionedObjectArn::new(
        record.created_by.realm_id,
        record.owner_node_id,
        "work",
        "links/in.txt",
        Ulid::from_bytes([15; 16]),
    )
    .unwrap();
    for (destination, link) in [("inputs/in.txt", None), ("inputs/linked.txt", Some(link))] {
        record.captured_inputs.push(CapturedInput {
            destination_key: destination.to_string(),
            source_node_id: record.owner_node_id,
            version_id: Ulid::from_bytes([13; 16]),
            content: InputContent::Blake3([9; 32]),
            bytes: 3,
            policies: Vec::new(),
            source_group_id: Default::default(),
            public: false,
            link,
            source_pin: None,
            database: None,
            releases: Vec::new(),
            releases_complete: false,
            grant: None,
            served_by: None,
        });
    }
    let value = parse(&record, &spec);
    let graph = value["@graph"].as_array().unwrap();
    let id_of = |name: &str| {
        let file = graph.iter().find(|entity| entity["name"] == name);
        file.expect("input entity")["@id"].clone()
    };
    let exact = VersionedObjectArn::new(
        record.created_by.realm_id,
        record.owner_node_id,
        "src",
        "in.txt",
        Ulid::from_bytes([13; 16]),
    )
    .unwrap()
    .to_w3id();
    let content = aruna_core::structs::storage::data::identity::content_id([9; 32]);
    assert_eq!(id_of("Input sample"), content);
    assert_eq!(id_of("Linked sample"), exact);
    assert!(
        !graph
            .iter()
            .any(|entity| entity["@id"] == "s3://src/in.txt")
    );
    assert!(craqle::validate_rocrate_jsonld(&value.to_string()).is_ok());
}

#[test]
fn repeated_reference_kept() {
    // The same linked file used as two inputs keeps two distinct file entities in the crate.
    use aruna_core::structs::storage::origin::SourcePin;
    let (mut record, mut spec) = execution_record();
    let mut second = spec.inputs[0].clone();
    second.dest_key = "inputs/in2.txt".to_string();
    second.name = Some("Second use".to_string());
    spec.inputs.push(second);
    let version_id = Ulid::from_bytes([13; 16]);
    for destination in ["inputs/in.txt", "inputs/in2.txt"] {
        record.captured_inputs.push(CapturedInput {
            destination_key: destination.to_string(),
            source_node_id: record.owner_node_id,
            version_id,
            content: InputContent::Reference {
                etag: Some("\"v1\"".to_string()),
                range_bound: true,
            },
            bytes: 3,
            policies: Vec::new(),
            source_group_id: Ulid::from_bytes([21; 16]),
            public: false,
            link: None,
            source_pin: Some(SourcePin {
                url: Some("https://example.org/in.txt".to_string()),
                path: "in.txt".to_string(),
                source_version: Some("v1".to_string()),
            }),
            database: None,
            releases: Vec::new(),
            releases_complete: true,
            grant: None,
            served_by: None,
        });
    }
    let value = parse(&record, &spec);
    let graph = value["@graph"].as_array().unwrap();
    let find = |name: &str| {
        graph
            .iter()
            .find(|entity| entity["name"] == name)
            .expect("input entity")
    };
    let first = find("Input sample");
    let second = find("Second use");
    assert_ne!(first["@id"], second["@id"]);
    assert_eq!(first["contentUrl"], second["contentUrl"]);
    let action = graph.iter().find(|e| e["@type"] == "CreateAction").unwrap();
    assert_eq!(action["object"].as_array().unwrap().len(), 2);
    assert_ne!(action["object"][0]["@id"], action["object"][1]["@id"]);
    let checked = craqle::validate_rocrate_jsonld(&value.to_string());
    assert!(checked.is_ok(), "{checked:?}");
}

#[test]
fn uncaptured_keeps_location() {
    // An input without a captured version keeps its location as its only `contentUrl`.
    let (record, spec) = execution_record();
    let value = parse(&record, &spec);
    let graph = value["@graph"].as_array().unwrap();
    let input = graph
        .iter()
        .find(|entity| entity["name"] == "Input sample")
        .expect("input entity");
    assert_eq!(input["contentUrl"], "s3://src/in.txt");
}

#[test]
fn command_quotes_arguments() {
    let (_, mut spec) = execution_record();
    spec.entrypoint = Some(vec!["/bin/echo".to_string()]);
    spec.command = vec![String::new(), "it's ready".to_string()];
    assert_eq!(command_line(&spec), "/bin/echo '' 'it'\"'\"'s ready'");
}

#[test]
fn failed_run_status() {
    // A nonzero exit yields FailedActionStatus and an error string.
    let (mut record, spec) = execution_record();
    record.state = JobState::Failed;
    if let Some(JobResultPayload::Execution { exit_code, .. }) = &mut record.result {
        *exit_code = Some(2);
    }
    let value = parse(&record, &spec);
    let graph = value["@graph"].as_array().unwrap();
    let action = graph
        .iter()
        .find(|e| e["@type"] == "CreateAction")
        .expect("action");
    assert_eq!(
        action["actionStatus"]["@id"],
        "http://schema.org/FailedActionStatus"
    );
    assert_eq!(action["error"], "exit code 2");
}
