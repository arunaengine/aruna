//! Tests metadata clocks, query variants, raw revision quotas and replay, and event encodings.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::{
    EVENT_LIMIT, GraphLifecycleRecord, MetadataBatchSource, MetadataBearerToken,
    MetadataClockRelation, MetadataDeleteRecord, MetadataEventPayload, MetadataEventRecord,
    MetadataLifecycleRecord, MetadataQueryResults, RAW_BYTES_LIMIT, apply_raw_remove,
    apply_raw_upsert, compare_metadata_clocks, raw_holds_private, raw_quotas, resolve_raw_revision,
};
use crate::id::NodeId;
use crate::structs::identity::realm::RealmId;
use crate::structs::placement::record::PlacementRef;
use crate::structs::storage::metadata_registry::MetadataRegistryRecord;
use crate::testing::batch_payload;
use crate::user::id::UserId;
use craqle::{ActorId, VectorClock};
use std::collections::BTreeMap;
use ulid::Ulid;

#[test]
fn compares_metadata_clocks() {
    let empty = VectorClock::default();
    let local = VectorClock(BTreeMap::from([(ActorId::from_bytes([1u8; 32]), 2)]));
    let remote = VectorClock(BTreeMap::from([(ActorId::from_bytes([1u8; 32]), 1)]));
    let concurrent = VectorClock(BTreeMap::from([(ActorId::from_bytes([2u8; 32]), 1)]));

    assert_eq!(
        compare_metadata_clocks(&empty, &empty),
        MetadataClockRelation::Equal
    );
    assert_eq!(
        compare_metadata_clocks(&local, &remote),
        MetadataClockRelation::LocalAhead
    );
    assert_eq!(
        compare_metadata_clocks(&remote, &local),
        MetadataClockRelation::RemoteAhead
    );
    assert_eq!(
        compare_metadata_clocks(&local, &concurrent),
        MetadataClockRelation::Concurrent
    );
}

// Only a create and a save of the whole crate say themselves who may read. Every other change
// repeats what its author knew, so it closes nothing.
#[test]
fn whole_saves_close() {
    let mut event = create_event(Ulid::from_parts(1, 1), Ulid::from_parts(2, 1));
    let jsonld = "{}".to_string();
    let saved = MetadataBatchSource::ReplaceRoCrate {
        jsonld: jsonld.clone(),
    };
    let entry = MetadataBatchSource::UpsertContextualEntity { jsonld };
    let checkpoint = MetadataEventPayload::Checkpoint { snapshot: None };
    for (payload, closes) in [
        (event.payload.clone(), true),
        (batch_payload(saved), true),
        (batch_payload(entry), false),
        (checkpoint, false),
    ] {
        event.payload = payload;
        for public in [false, true] {
            event.record.public = public;
            assert_eq!(event.closes(), closes && !public, "{:?}", event.payload);
        }
    }
}

#[test]
fn metadata_query_variants() {
    assert_eq!(
        MetadataQueryResults::Solutions(Vec::new()).kind(),
        "solutions"
    );
    assert_eq!(MetadataQueryResults::Boolean(true).kind(), "boolean");
    assert_eq!(MetadataQueryResults::Graph(Vec::new()).kind(), "graph");
}

fn node(seed: u8) -> NodeId {
    iroh::SecretKey::from_bytes(&[seed; 32]).public()
}

#[test]
fn logs_event_size() {
    let mut event = create_event(Ulid::from(1), Ulid::from(2));
    let create = crate::storage_entries::logged_event_entries(&event).expect("entries");
    let [(_, create_key, _)] = create.as_slice() else {
        panic!("a create has no size row");
    };
    assert_eq!(create_key.as_ref(), event.record.document_id.to_bytes());
    event.payload = MetadataEventPayload::Checkpoint { snapshot: None };
    let entries = crate::storage_entries::logged_event_entries(&event).expect("entries");
    let [(log_space, log_key, log), (size_space, size_key, size)] = entries.as_slice() else {
        panic!("an event log row and a size row");
    };
    assert_eq!(*log_space, crate::keyspaces::EVENT_LOG_KEYSPACE);
    assert_eq!(*size_space, crate::keyspaces::EVENT_SIZE_KEYSPACE);
    assert_eq!(size_key, log_key, "both rows share the event log key");
    let size: super::EventSize = postcard::from_bytes(size).expect("size decodes");
    assert_eq!(size.node_id, event.node_id);
    assert_eq!(size.bytes, log.len() as u64);
}

// A lookup by event id finds the create and a later event, and no other event in their place.
#[test]
fn finds_logged_events() {
    use crate::storage_entries::{create_event_entry, logged_event_reads, logged_event_value};
    let create = create_event(Ulid::from(1), Ulid::from(2));
    let mut later = create_event(Ulid::from(1), Ulid::from(3));
    later.payload = MetadataEventPayload::Checkpoint { snapshot: None };
    let rows = [&create, &later].map(|event| create_event_entry(event).unwrap());
    let find = |event_id: u128| {
        let reads = logged_event_reads(Ulid::from(1), Ulid::from(event_id));
        let mut values = reads.into_iter().map(|(space, key)| {
            let row = rows.iter().find(|row| (row.0, &row.1) == (space, &key));
            row.map(|row| row.2.clone())
        });
        logged_event_value(Ulid::from(event_id), &mut values)
    };
    assert_eq!(find(2).as_ref(), Some(&rows[0].2));
    assert_eq!(find(3).as_ref(), Some(&rows[1].2));
    assert_eq!(find(4), None);
}

fn create_event(document_id: Ulid, event_id: Ulid) -> MetadataEventRecord {
    let realm_id = RealmId::from_bytes([8u8; 32]);
    let group_id = Ulid::generate();
    let document_path = "datasets/lifecycle";
    let record = MetadataRegistryRecord {
        realm_id,
        group_id,
        document_id,
        document_path: document_path.to_string(),
        graph_iri: MetadataRegistryRecord::graph_iri_for(document_id),
        public: true,
        permission_path: MetadataRegistryRecord::permission_path_for(
            &realm_id,
            group_id,
            document_path,
            document_id,
        ),
        placement: PlacementRef::NIL,
        holder_node_ids: vec![node(1)],
        created_at_ms: 1,
        updated_at_ms: 1,
        establishing_event_id: event_id,
        last_event_id: event_id,
    };
    MetadataEventRecord {
        event_id,
        record,
        user_id: UserId::local(Ulid::generate(), realm_id),
        node_id: node(1),
        payload: MetadataEventPayload::Scaffold {
            name: "Lifecycle".to_string(),
            description: "Lifecycle envelope".to_string(),
            date_published: "2026-01-01".to_string(),
            license: Some("https://creativecommons.org/licenses/by/4.0/".to_string()),
        },
        occurred_at_ms: 1,
    }
}

fn raw_event(
    document_id: Ulid,
    event_id: Ulid,
    updated_at_ms: u64,
    payload: MetadataEventPayload,
) -> MetadataEventRecord {
    let mut event = create_event(document_id, event_id);
    event.record.updated_at_ms = updated_at_ms;
    event.record.last_event_id = event_id;
    event.occurred_at_ms = updated_at_ms;
    event.payload = payload;
    event
}

#[test]
fn raw_quotas_sum() {
    let document_id = Ulid::generate();
    let create = create_event(document_id, Ulid::from_parts(1, 1));
    let create_bytes = u64::try_from(postcard::to_allocvec(&create).unwrap().len()).unwrap();
    let budgets = raw_quotas(
        document_id,
        &[node(2), node(1), node(2)],
        node(2),
        create_bytes,
    )
    .unwrap();

    let mut expected = [node(1), node(2)];
    expected.sort_unstable_by(|left, right| left.as_bytes().cmp(right.as_bytes()));
    assert_eq!(budgets.len(), 2);
    assert_eq!(budgets[0].node_id, expected[0]);
    assert_eq!(budgets[1].node_id, expected[1]);
    assert_eq!(
        budgets.iter().map(|budget| budget.event_limit).sum::<u32>(),
        EVENT_LIMIT
    );
    assert_eq!(
        budgets.iter().map(|budget| budget.byte_limit).sum::<u64>(),
        RAW_BYTES_LIMIT
    );
    let creator = budgets
        .iter()
        .find(|budget| budget.node_id == node(2))
        .unwrap();
    assert_eq!(creator.events, 1);
    assert_eq!(creator.encoded_bytes, create_bytes);
    assert!(
        budgets
            .iter()
            .all(|budget| budget.events <= budget.event_limit)
    );
}

#[test]
fn raw_quotas_reject() {
    let document_id = Ulid::generate();
    assert!(raw_quotas(document_id, &[], node(1), 0).is_none());
    assert!(raw_quotas(document_id, &[node(1)], node(2), 0).is_none());
    assert!(raw_quotas(document_id, &[node(1)], node(1), RAW_BYTES_LIMIT + 1,).is_none());
}

#[test]
fn raw_revision_replays() {
    let document_id = Ulid::generate();
    let base_id = Ulid::from_parts(2, 0);
    let context_id = Ulid::from_parts(3, 0);
    let data_id = Ulid::from_parts(4, 0);
    let base = serde_json::json!({
        "@context": "https://w3id.org/ro/crate/1.2/context",
        "@graph": [
            {
                "@id": "ro-crate-metadata.json",
                "@type": "CreativeWork",
                "about": { "@id": "./" }
            },
            {
                "@id": "./",
                "@type": "Dataset",
                "name": "crate"
            },
            {
                "@id": "#person",
                "@type": "Person",
                "name": "before",
                "affiliation": { "@id": "#org" }
            }
        ]
    });
    let events = vec![
        raw_event(
            document_id,
            base_id,
            2,
            MetadataEventPayload::RoCrate {
                jsonld: base.to_string(),
            },
        ),
        raw_event(
            document_id,
            context_id,
            3,
            batch_payload(MetadataBatchSource::UpsertContextualEntity {
                jsonld: serde_json::json!({
                    "@id": "#person",
                    "@type": "Person",
                    "name": "after"
                })
                .to_string(),
            }),
        ),
        raw_event(
            document_id,
            data_id,
            4,
            batch_payload(MetadataBatchSource::UpsertDataEntity {
                jsonld: serde_json::json!({
                    "@id": "data/file.txt",
                    "@type": "File",
                    "name": "file"
                })
                .to_string(),
            }),
        ),
    ];

    let revision = resolve_raw_revision(&events).unwrap().unwrap();
    let raw: serde_json::Value = serde_json::from_str(&revision.jsonld).unwrap();
    let graph = raw["@graph"].as_array().unwrap();
    let person = graph
        .iter()
        .find(|entry| entry["@id"] == "#person")
        .unwrap();
    assert_eq!(person["name"], "after");
    assert_eq!(person["affiliation"]["@id"], "#org");
    let root = graph.iter().find(|entry| entry["@id"] == "./").unwrap();
    assert_eq!(root["hasPart"][0]["@id"], "./data/file.txt");
    assert_eq!(revision.winning_event_id, data_id);
}

// The event id orders the texts as it orders the graph, also if the clock of its author was behind.
#[test]
fn raw_uses_lww() {
    let document_id = Ulid::generate();
    let newer_id = Ulid::from_parts(2, 0);
    let later_id = Ulid::from_parts(3, 0);
    let document = |name: &str| {
        serde_json::json!({
            "@context": "https://w3id.org/ro/crate/1.2/context",
            "@graph": [{ "@id": "./", "@type": "Dataset", "name": name }]
        })
        .to_string()
    };
    let events = vec![
        raw_event(
            document_id,
            newer_id,
            10,
            MetadataEventPayload::RoCrate {
                jsonld: document("earlier event"),
            },
        ),
        raw_event(
            document_id,
            later_id,
            9,
            batch_payload(MetadataBatchSource::ReplaceRoCrate {
                jsonld: document("winner"),
            }),
        ),
    ];

    let revision = resolve_raw_revision(&events).unwrap().unwrap();
    let raw: serde_json::Value = serde_json::from_str(&revision.jsonld).unwrap();
    assert_eq!(raw["@graph"][0]["name"], "winner");
    assert_eq!(revision.winning_event_id, later_id);

    // Whether the text is private follows the event that it comes from and the changes after it.
    for (first, second, private) in [
        (true, true, false),
        (false, true, false),
        (true, false, true),
    ] {
        let mut events = events.clone();
        (events[0].record.public, events[1].record.public) = (first, second);
        assert_eq!(raw_holds_private(&events), private, "{first} {second}");
    }
}

#[test]
fn raw_context_digest() {
    let document_id = Ulid::generate();
    let event_id = Ulid::from_parts(2, 0);
    let jsonld = r#"{"@context":[ "https://w3id.org/ro/crate/1.2/context" ],"@graph":[]}"#;
    let events = vec![raw_event(
        document_id,
        event_id,
        1,
        MetadataEventPayload::RoCrate {
            jsonld: jsonld.to_string(),
        },
    )];

    let revision = resolve_raw_revision(&events).unwrap().unwrap();
    assert_eq!(
        revision.context_digest,
        *blake3::hash(br#"[ "https://w3id.org/ro/crate/1.2/context" ]"#).as_bytes()
    );
    assert!(revision.dataset_digest.is_some());
}

#[test]
fn raw_aliases_apply() {
    let mut document = serde_json::json!({
        "@context": [
            "https://w3id.org/ro/crate/1.2/context",
            {
                "items": "@graph",
                "node": "@id",
                "relation": "http://schema.org/about",
                "parts": "http://schema.org/hasPart"
            }
        ],
        "items": [
            {
                "node": "ro-crate-metadata.json",
                "@type": "CreativeWork",
                "relation": {"node": "./"}
            },
            {
                "node": "./",
                "@type": "Dataset",
                "parts": []
            }
        ]
    });
    let entity = serde_json::json!({
        "node": "data/a.txt",
        "@type": "File",
        "name": "a"
    })
    .to_string();

    apply_raw_upsert(&mut document, &entity, (true, false)).unwrap();

    assert_eq!(document["items"][2]["node"], "./data/a.txt");
    assert_eq!(document["items"][1]["parts"][0]["@id"], "./data/a.txt");
}

#[test]
fn raw_remove_drops() {
    // The entity and the root's link go; another entity's reference to it stays.
    let mut document = serde_json::json!({
        "@context": "https://w3id.org/ro/crate/1.2/context",
        "@graph": [
            {"@id": "ro-crate-metadata.json", "about": {"@id": "./"}},
            {"@id": "./", "@type": "Dataset",
             "hasPart": [{"@id": "./a.txt"}, {"@id": "./b.txt"}]},
            {"@id": "./a.txt", "@type": "File", "name": "a"},
            {"@id": "./b.txt", "@type": "File", "name": "b"},
            {"@id": "#notes", "@type": "CreativeWork", "about": {"@id": "./a.txt"}}
        ]
    });
    apply_raw_remove(&mut document, "a.txt").unwrap();
    let graph = document["@graph"].as_array().unwrap();
    assert!(graph.iter().all(|entity| entity["@id"] != "./a.txt"));
    assert_eq!(graph[1]["hasPart"], serde_json::json!([{"@id": "./b.txt"}]));
    assert_eq!(graph[3]["about"]["@id"], "./a.txt");
}

#[test]
fn raw_replace_drops() {
    let mut document = serde_json::json!({
        "@context": "https://w3id.org/ro/crate/1.2/context",
        "@graph": [
            {"@id": "./", "@type": "Dataset", "hasPart": [{"@id": "./a.txt"}]},
            {"@id": "./a.txt", "@type": "File", "name": "a", "contentSize": "5"}
        ]
    });
    let entity = r#"{"@id":"./a.txt","@type":"File","name":"b"}"#;
    apply_raw_upsert(&mut document, entity, (true, true)).unwrap();
    let file = &document["@graph"][1];
    assert_eq!(file["name"], "b");
    assert!(file.get("contentSize").is_none());
    assert_eq!(document["@graph"][0]["hasPart"][0]["@id"], "./a.txt");
}

#[test]
fn raw_overrides_preserved() {
    let mut document = serde_json::json!({
        "@context": [
            "https://w3id.org/ro/crate/1.2/context",
            {
                "about": "https://example.test/about",
                "hasPart": "https://example.test/hasPart"
            }
        ],
        "@graph": [
            {
                "@id": "ro-crate-metadata.json",
                "@type": "CreativeWork",
                "http://schema.org/about": {"@id": "./"}
            },
            {
                "@id": "./",
                "@type": "Dataset",
                "hasPart": "preserved"
            }
        ]
    });
    let entity = serde_json::json!({
        "@id": "data/a.txt",
        "@type": "File"
    })
    .to_string();

    apply_raw_upsert(&mut document, &entity, (true, false)).unwrap();

    assert_eq!(document["@graph"][1]["hasPart"], "preserved");
    assert_eq!(
        document["@graph"][1]["https://schema.org/hasPart"][0]["@id"],
        "./data/a.txt"
    );
}

#[test]
fn metadata_document_event() {
    let document_id = Ulid::generate();
    let event_id = Ulid::generate();
    let create = create_event(document_id, event_id);

    let lifecycle = MetadataLifecycleRecord::Upsert {
        event: Box::new(create.clone()),
    };

    assert_eq!(lifecycle.document_id(), document_id);
    assert_eq!(lifecycle.event_id(), event_id);
    assert_eq!(
        postcard::from_bytes::<MetadataLifecycleRecord>(
            &postcard::to_allocvec(&lifecycle).expect("lifecycle serializes")
        )
        .expect("lifecycle decodes"),
        lifecycle
    );
}

#[test]
fn lifecycle_variant_tags() {
    // Postcard encodes the variant index first; stored rows and sync ops depend on it.
    let create = create_event(Ulid::from(1), Ulid::from(2));
    let plain = MetadataLifecycleRecord::for_event(create.clone(), None);
    let noted = MetadataLifecycleRecord::for_event(create.clone(), Some("Add run".into()));
    let old = postcard::to_allocvec(&plain).expect("lifecycle serializes");
    let new = postcard::to_allocvec(&noted).expect("lifecycle serializes");

    assert_eq!(old[0], 0);
    assert_eq!(new[0], 2);
    assert_eq!(
        old[1..],
        postcard::to_allocvec(&create).expect("event serializes")[..]
    );
    let decoded: MetadataLifecycleRecord = postcard::from_bytes(&new).expect("decodes");
    assert_eq!(decoded.message(), Some("Add run"));
    assert_eq!(decoded.upsert(), Some(&create));
    assert_eq!(plain.message(), None);
}

#[test]
fn metadata_document_fence() {
    let document_id = Ulid::generate();
    let event_id = Ulid::generate();
    let deleted_after_id = Ulid::generate();
    let realm_id = RealmId::from_bytes([9u8; 32]);
    let group_id = Ulid::generate();
    let graph_iri = MetadataRegistryRecord::graph_iri_for(document_id);
    let tombstone =
        GraphLifecycleRecord::deleted(graph_iri.clone(), realm_id, group_id, document_id, 2);

    let lifecycle = MetadataLifecycleRecord::Delete {
        event: MetadataDeleteRecord {
            event_id,
            tombstone: tombstone.clone(),
            deleted_after_id,
        },
    };

    assert_eq!(lifecycle.document_id(), document_id);
    assert_eq!(lifecycle.event_id(), event_id);
    let MetadataLifecycleRecord::Delete { event } = lifecycle else {
        panic!("expected delete lifecycle record");
    };
    assert_eq!(event.tombstone, tombstone);
    assert_eq!(event.deleted_after_id, deleted_after_id);
}

#[test]
fn debug_hides_token() {
    // A peer reply logged with `?` must never print the credential.
    let token = MetadataBearerToken::new("super-secret-value").unwrap();
    let rendered = format!("{token:?}");
    assert!(!rendered.contains("super-secret-value"));
    assert!(format!("{:?}", Some(token)).contains("redacted"));
}
