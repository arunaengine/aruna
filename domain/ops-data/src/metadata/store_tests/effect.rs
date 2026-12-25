//! Tests metadata effects: entity plans, merge convergence and read error mapping.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::auth::{auth_storage, node_id_seed};
use super::*;
use aruna_core::metadata::MetadataBatch;
use aruna_core::metadata::MetadataBatchSource;
use aruna_core::metadata::MetadataCrateRequest;
use aruna_core::metadata::MetadataGraphPolicy;
use aruna_core::metadata::MetadataQuadOp;
use aruna_core::metadata::MetadataRequestDurability;
use aruna_core::metadata::protocol::{MetadataReadError, metadata_read_error};
pub(super) fn memory_handle(storage: StorageHandle) -> (TempDir, DriverContext) {
    let metadata_dir = tempdir().expect("metadata dir");
    let graph_handle = aruna_rdf_graph::GraphHandle::open(
        metadata_dir.path(),
        node_id_seed(9),
        None,
        storage.clone(),
        aruna_rdf_graph::GraphOptions::default()
            .with_search_storage(aruna_rdf_graph::MetadataSearchStorage::Memory),
    )
    .expect("metadata handle opens");
    storage.install_metadata_indexes(metadata_dir.path());
    (metadata_dir, graph_context(storage, graph_handle))
}

async fn plan_entity(
    handle: &DriverContext,
    graph_iri: &str,
    actor: u8,
    name: &str,
) -> MetadataBatch {
    let event = send_metadata_effect(
        handle,
        MetadataEffect::PlanBatch {
            graph_iri: graph_iri.to_string(),
            actor: [actor; 32],
            counter: 1,
            source: MetadataBatchSource::UpsertContextualEntity {
                jsonld: format!(r##"{{"@id":"#{name}","@type":"Person","name":"{name}"}}"##),
            },
        },
    )
    .await;
    let Event::Metadata(MetadataEvent::BatchPlanned { batch, .. }) = event else {
        panic!("expected a planned batch, got {event:?}");
    };
    batch
}

async fn merge_into(handle: &DriverContext, graph_iri: &str, batch: &MetadataBatch) -> bool {
    let event = send_metadata_effect(
        handle,
        MetadataEffect::MergeBatch {
            graph_iri: graph_iri.to_string(),
            batch: batch.clone(),
        },
    )
    .await;
    let Event::Metadata(MetadataEvent::BatchMerged { applied, .. }) = event else {
        panic!("expected a merged batch, got {event:?}");
    };
    applied
}

async fn graph_state(handle: &DriverContext, graph_iri: &str) -> Vec<(String, String, String)> {
    let event = send_metadata_effect(
        handle,
        MetadataEffect::GraphSnapshot {
            graph_iri: graph_iri.to_string(),
        },
    )
    .await;
    let Event::Metadata(MetadataEvent::GraphSnapshotResult { snapshot, .. }) = event else {
        panic!("expected a graph snapshot, got {event:?}");
    };
    let mut quads = snapshot
        .quads
        .into_iter()
        .map(|quad| (quad.subject.0, quad.predicate.0, quad.object.0))
        .collect::<Vec<_>>();
    quads.sort();
    quads
}

#[tokio::test]
async fn plan_needs_graph() {
    // A graph this node has not materialized yet is a lagging replica, so
    // planning defers instead of rejecting the change set for good.
    let (_storage_dir, storage) = auth_storage();
    let (_metadata_dir, handle) = memory_handle(storage);

    let event = send_metadata_effect(
        &handle,
        MetadataEffect::PlanBatch {
            graph_iri: "urn:test:orset:absent".to_string(),
            actor: [7u8; 32],
            counter: 1,
            source: MetadataBatchSource::UpsertDataEntity {
                jsonld: r#"{"@id":"./latest.txt","@type":"File","name":"latest.txt"}"#.to_string(),
            },
        },
    )
    .await;

    assert!(matches!(
        event,
        Event::Metadata(MetadataEvent::Error {
            error: MetadataError::GraphNotFound,
            ..
        })
    ));
}

#[test]
fn read_error_mapping() {
    assert_eq!(
        metadata_read_error(MetadataError::GraphNotFound),
        MetadataReadError::NotFound
    );
    assert_eq!(
        metadata_read_error(MetadataError::Backend("storage".to_string())),
        MetadataReadError::Unavailable
    );
}
#[tokio::test]
async fn merges_converge() {
    // Two holders plan against the same base and merge in opposite orders.
    let graph_iri = "urn:test:orset:converge";
    let (_left_storage_dir, left_storage) = auth_storage();
    let (_left_dir, left) = memory_handle(left_storage);
    let (_right_storage_dir, right_storage) = auth_storage();
    let (_right_dir, right) = memory_handle(right_storage);
    let request = MetadataCrateRequest {
        graph_iri: graph_iri.to_string(),
        name: "Converge".to_string(),
        description: "OR-Set convergence".to_string(),
        date_published: "2026-08-26".to_string(),
        license: None,
        policy: MetadataGraphPolicy {
            public: true,
            permission_paths: Vec::new(),
        },
        durability: MetadataRequestDurability::Durable,
        deterministic_actor: Some([1u8; 32]),
    };
    for handle in [&left, &right] {
        assert!(matches!(
            send_metadata_effect(
                handle,
                MetadataEffect::CreateCrate {
                    request: Box::new(request.clone()),
                }
            )
            .await,
            Event::Metadata(MetadataEvent::CreateCrateResult { .. })
        ));
    }

    let first = plan_entity(&left, graph_iri, 2, "ada").await;
    let second = plan_entity(&right, graph_iri, 3, "grace").await;
    assert!(merge_into(&left, graph_iri, &first).await);
    assert!(merge_into(&left, graph_iri, &second).await);
    assert!(merge_into(&right, graph_iri, &second).await);
    assert!(merge_into(&right, graph_iri, &first).await);
    assert!(
        !merge_into(&left, graph_iri, &first).await,
        "a batch dot the clock already covers is a no-op"
    );

    let left_render = export_rocrate_jsonld(&left, graph_iri.to_string())
        .await
        .expect("left render");
    let right_render = export_rocrate_jsonld(&right, graph_iri.to_string())
        .await
        .expect("right render");
    assert_eq!(left_render, right_render);
    // The export renders only entities the crate references, so both
    // concurrent adds are checked against the authoritative graph state.
    let left_state = graph_state(&left, graph_iri).await;
    assert_eq!(left_state, graph_state(&right, graph_iri).await);
    for subject in ["<#ada>", "<#grace>"] {
        assert!(left_state.iter().any(|(held, ..)| held == subject));
    }
}

#[tokio::test]
async fn patch_reads_words() {
    // An entity sent alone gives the data it gives inside a full crate of the same version, and
    // the id that was sent removes it again.
    let cases = [
        ("1.2", ROCRATE_12, "./flow.cwl"),
        ("1.3", ROCRATE_13, "wfdesc:flow/1"),
    ];
    for (version, source, id) in cases {
        let graph_iri = format!("urn:fixture:aruna:rocrate:{version}");
        let entity = |path: &str| {
            serde_json::json!({
                "@id": id,
                "@type": ["File", "ComputationalWorkflow"],
                "name": "flow",
                "localPath": path,
                "input": {"@id": "#parameter"},
                "additionalType": {"@id": "wfdesc:Workflow"},
                "isBasedOn": {"@id": id},
                "prov:wasDerivedFrom": {"@id": "https://example.org/flow"},
                "schema:path": "s3://lab/flow.cwl",
                "conformsTo": {"@id": "https://example.org/profile"},
                "http://schema.org/conformsTo": {"@id": "https://example.org/other"}
            })
        };
        let mut document: serde_json::Value = serde_json::from_str(source).expect("fixture");
        document["@graph"][1]["hasPart"] = serde_json::json!({"@id": id});
        let entities = document["@graph"].as_array_mut().expect("graph");
        entities.push(entity("old.cwl"));
        let (_storage_dir, storage) = auth_storage();
        let (_metadata_dir, handle) = memory_handle(storage);
        let request = ApplyRoCrateRequest {
            graph_iri: graph_iri.clone(),
            jsonld: document.to_string(),
            policy: MetadataGraphPolicy {
                public: true,
                permission_paths: Vec::new(),
            },
            durability: MetadataRequestDurability::Durable,
            deterministic_actor: None,
        };
        send_metadata_effect(&handle, MetadataEffect::ApplyRoCrate { request }).await;
        let mut expected = graph_state(&handle, &graph_iri).await;
        for (_, _, object) in &mut expected {
            *object = object.replace("old.cwl", "new.cwl");
        }

        let plan = MetadataEffect::PlanBatch {
            graph_iri: graph_iri.clone(),
            actor: [2u8; 32],
            counter: 1,
            source: MetadataBatchSource::UpsertDataEntity {
                jsonld: entity("new.cwl").to_string(),
            },
        };
        let event = send_metadata_effect(&handle, plan).await;
        let Event::Metadata(MetadataEvent::BatchPlanned { batch, .. }) = event else {
            panic!("expected a planned batch, got {event:?}");
        };
        assert!(merge_into(&handle, &graph_iri, &batch).await);

        assert_eq!(
            graph_state(&handle, &graph_iri).await,
            expected,
            "{version}"
        );

        let plan = MetadataEffect::PlanBatch {
            graph_iri: graph_iri.clone(),
            actor: [2u8; 32],
            counter: 2,
            source: MetadataBatchSource::RemoveDataEntity { id: id.to_string() },
        };
        let event = send_metadata_effect(&handle, plan).await;
        let Event::Metadata(MetadataEvent::BatchPlanned { batch, .. }) = event else {
            panic!("expected a planned removal, got {event:?}");
        };
        assert!(merge_into(&handle, &graph_iri, &batch).await);
        let state = graph_state(&handle, &graph_iri).await;
        assert!(state.iter().all(|(held, ..)| !held.contains("flow")));
    }
}

#[tokio::test]
async fn old_spelling_found() {
    // An entry that was stored before ids were encoded is changed and removed under the id it has.
    let graph_iri = "urn:fixture:aruna:rocrate:1.2";
    let (_storage_dir, storage) = auth_storage();
    let (_metadata_dir, handle) = memory_handle(storage);
    let request = ApplyRoCrateRequest {
        graph_iri: graph_iri.to_string(),
        jsonld: ROCRATE_12.to_string(),
        policy: MetadataGraphPolicy {
            public: true,
            permission_paths: Vec::new(),
        },
        durability: MetadataRequestDurability::Durable,
        deterministic_actor: None,
    };
    send_metadata_effect(&handle, MetadataEffect::ApplyRoCrate { request }).await;
    let plan = async |counter, source| {
        let plan = MetadataEffect::PlanBatch {
            graph_iri: graph_iri.to_string(),
            actor: [2u8; 32],
            counter,
            source,
        };
        match send_metadata_effect(&handle, plan).await {
            Event::Metadata(MetadataEvent::BatchPlanned { batch, .. }) => Some(batch),
            Event::Metadata(MetadataEvent::Error { .. }) => None,
            event => panic!("expected a planned batch, got {event:?}"),
        }
    };
    let file = |id: &str, name: &str| MetadataBatchSource::UpsertDataEntity {
        jsonld: format!(r#"{{"@id":"{id}","@type":"File","name":"{name}"}}"#),
    };
    let mut added = plan(1, file("./scan%25[1].png", "scan")).await.unwrap();
    let old = |term: &mut String| *term = term.replace("%5B1%5D", "[1]");
    for op in &mut added.ops {
        if let MetadataQuadOp::Add {
            subject, object, ..
        } = op
        {
            old(subject);
            old(object);
        }
    }
    assert!(merge_into(&handle, graph_iri, &added).await);
    let stored = async || -> Vec<String> {
        let state = graph_state(&handle, graph_iri).await.into_iter();
        let names = state.filter(|(subject, predicate, _)| {
            subject.contains("scan") && predicate.ends_with("/name>")
        });
        names.map(|(_, _, name)| name).collect()
    };
    assert_eq!(stored().await, ["\"scan\""]);

    let changed = plan(2, file("./scan%25[1].png", "new")).await.unwrap();
    assert!(merge_into(&handle, graph_iri, &changed).await);
    assert_eq!(stored().await, ["\"new\""]);

    // An encoded entry beside it is another one, and each is removed under its own id.
    let encoded = "./scan%25%5B1%5D.png";
    let second = plan(3, file(encoded, "second")).await.unwrap();
    assert!(merge_into(&handle, graph_iri, &second).await);
    for (counter, id, left) in [
        (4, "./scan%25[1].png", &["\"second\""][..]),
        (5, encoded, &[]),
    ] {
        let id = id.to_string();
        let removal = MetadataBatchSource::RemoveDataEntity { id };
        let removal = plan(counter, removal).await.unwrap();
        assert!(merge_into(&handle, graph_iri, &removal).await);
        assert_eq!(stored().await, left);
    }
    let state = graph_state(&handle, graph_iri).await;
    assert!(state.iter().all(|(subject, ..)| !subject.contains("scan")));

    // `./scan%2520b.png` names another file than `./scan%20b.png`, which is the only one stored.
    let beside = plan(6, file("./scan%20b.png", "beside")).await.unwrap();
    assert!(merge_into(&handle, graph_iri, &beside).await);
    let id = "./scan%2520b.png".to_string();
    let removal = MetadataBatchSource::RemoveDataEntity { id };
    assert_eq!(plan(7, removal).await, None);
    let other = plan(7, file("./scan%2520b.png", "other")).await.unwrap();
    assert!(merge_into(&handle, graph_iri, &other).await);
    let mut names = stored().await;
    names.sort();
    assert_eq!(names, ["\"beside\"", "\"other\""]);
}

#[tokio::test]
async fn patch_keeps_rest() {
    // A patch replaces the properties it names; the entity keeps the ones it leaves out.
    let graph_iri = "urn:fixture:aruna:rocrate:1.2";
    let (_storage_dir, storage) = auth_storage();
    let (_metadata_dir, handle) = memory_handle(storage);
    let request = ApplyRoCrateRequest {
        graph_iri: graph_iri.to_string(),
        jsonld: ROCRATE_12.to_string(),
        policy: MetadataGraphPolicy {
            public: true,
            permission_paths: Vec::new(),
        },
        durability: MetadataRequestDurability::Durable,
        deterministic_actor: None,
    };
    send_metadata_effect(&handle, MetadataEffect::ApplyRoCrate { request }).await;

    let patches = [
        r#"{"@id":"./a.txt","@type":"File","name":"old","description":"kept"}"#,
        r#"{"@id":"./a.txt","@type":"File","name":"new"}"#,
    ];
    for (counter, jsonld) in (1..).zip(patches) {
        let plan = MetadataEffect::PlanBatch {
            graph_iri: graph_iri.to_string(),
            actor: [2u8; 32],
            counter,
            source: MetadataBatchSource::UpsertDataEntity {
                jsonld: jsonld.to_string(),
            },
        };
        let event = send_metadata_effect(&handle, plan).await;
        let Event::Metadata(MetadataEvent::BatchPlanned { batch, .. }) = event else {
            panic!("expected a planned batch, got {event:?}");
        };
        assert!(merge_into(&handle, graph_iri, &batch).await);
    }

    let render = export_rocrate_jsonld(&handle, graph_iri.to_string())
        .await
        .expect("render");
    let render: serde_json::Value = serde_json::from_str(&render).expect("render is JSON");
    let file = (render["@graph"].as_array().into_iter().flatten())
        .find(|entity| entity["description"] == "kept")
        .expect("the patch keeps the description");
    assert_eq!(file["name"], "new");
}
