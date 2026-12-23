//! Reads a node with far more documents than one read may load, in every way a caller can.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::export::seed_policy_docs;
use super::*;
use crate::metadata::local_query::LocalQueryOperation;
use crate::metadata::realm_counts::RealmDocumentsOperation;
use crate::metadata::text_search::LocalSearchOperation;
use aruna_core::metadata::{
    ApplyRoCrateRequest, MetadataEffect, MetadataEvent, MetadataGraphPolicy, MetadataQueryResults,
    MetadataRequestDurability,
};
use aruna_core::storage_entries::registry_write_entries;
use aruna_core::structured_id::StructuredId;
use aruna_runner::testing::{send_metadata_effect, write_entries};

/// More than the 1,024 records that a list, search or query could load before, and more than the
/// index rows one page looks at.
const DOCUMENTS: u64 = 2_500;

/// The documents that also have a graph: one that anyone may read, and a private one.
const OPEN: u64 = 1_900;
const HIDDEN: u64 = 1_901;

struct LargeNode {
    test: MetadataTest,
    group_id: GroupId,
}

impl LargeNode {
    /// Every fifth document is private.
    async fn new() -> Self {
        let node = Self {
            test: metadata_test(),
            group_id: Ulid::from_parts(5, 5),
        };
        seed_policy_docs(&node.test, node.group_id).await;
        let mut entries = Vec::new();
        for document in 1..=DOCUMENTS {
            entries.extend(registry_write_entries(&node.record(document)).unwrap());
        }
        write_entries(&node.test.context.storage_handle, entries).await;
        for document in [OPEN, HIDDEN] {
            node.apply_graph(document).await;
        }
        node
    }

    fn record(&self, document: u64) -> MetadataRegistryRecord {
        let mut record = public_record(self.group_id, Ulid::from_parts(document, 1));
        record.public = document % 5 != 1;
        record.updated_at_ms = document;
        record.document_path = format!("datasets/{document}");
        record.permission_path = MetadataRegistryRecord::permission_path_for(
            &TEST_REALM_ID,
            self.group_id,
            &record.document_path,
            record.document_id,
        );
        record
    }

    async fn apply_graph(&self, document: u64) {
        let record = self.record(document);
        let jsonld = serde_json::json!({
            "@context": "https://w3id.org/ro/crate/1.2/context",
            "@graph": [
                {
                    "@id": "ro-crate-metadata.json",
                    "@type": "CreativeWork",
                    "conformsTo": {"@id": "https://w3id.org/ro/crate/1.2"},
                    "about": {"@id": record.graph_iri}
                },
                {
                    "@id": record.graph_iri,
                    "@type": "Dataset",
                    "name": format!("nightjar {document}"),
                    "description": "One of many",
                    "datePublished": "2026-12-23",
                    "license": {"@id": "https://creativecommons.org/licenses/by/4.0/"}
                }
            ]
        });
        let request = ApplyRoCrateRequest {
            graph_iri: record.graph_iri.clone(),
            jsonld: jsonld.to_string(),
            policy: MetadataGraphPolicy {
                public: record.public,
                permission_paths: vec![record.permission_path.clone()],
            },
            durability: MetadataRequestDurability::Durable,
            deterministic_actor: None,
        };
        let apply = MetadataEffect::ApplyRoCrate { request };
        let event = send_metadata_effect(&self.test.context, apply).await;
        assert!(
            matches!(
                event,
                Event::Metadata(MetadataEvent::ApplyRoCrateResult { .. })
            ),
            "{event:?}"
        );
    }

    async fn list(&self, request: ListVisibleRequest) -> ListVisibleResult {
        let list = ListVisibleOperation::new((TEST_REALM_ID, None), request);
        let listed = drive(list, &self.test.context).await;
        listed.expect("the documents are listed")
    }
}

fn request(group_id: Option<GroupId>, order: MetadataListOrder) -> ListVisibleRequest {
    ListVisibleRequest {
        group_id,
        path_prefix: None,
        include_summary: false,
        limit: Some(100),
        after: None,
        offset: None,
        order,
        auth: None,
        bearer_token: None,
    }
}

fn numbers(page: &ListVisibleResult) -> Vec<u64> {
    let records = page.documents.iter().map(|document| &document.record);
    records.map(|record| record.updated_at_ms).collect()
}

// Every document anyone may read is listed once and in order, page by page, and the first page
// tells how many there are.
#[tokio::test]
async fn lists_many_documents() {
    let node = LargeNode::new().await;
    let mut readable: Vec<_> = (1..=DOCUMENTS).filter(|id| id % 5 != 1).collect();
    for order in [MetadataListOrder::Created, MetadataListOrder::Recent] {
        for group_id in [None, Some(node.group_id)] {
            let first = node.list(request(group_id, order)).await;
            assert_eq!(first.total_estimate, Some(readable.len()));
            assert!(first.complete);
            let (mut listed, mut next) = (numbers(&first), first.next);
            while next.is_some() {
                let page = ListVisibleRequest {
                    after: next,
                    ..request(group_id, order)
                };
                let page = node.list(page).await;
                assert_eq!(page.total_estimate, None);
                listed.extend(numbers(&page));
                next = page.next;
            }
            assert_eq!(listed, readable, "{order:?} {group_id:?}");
            let deep = ListVisibleRequest {
                offset: Some(1_500),
                ..request(group_id, order)
            };
            let deep = numbers(&node.list(deep).await);
            assert_eq!(deep, readable[1_500..1_600], "an offset still works");
        }
        readable.reverse();
    }
}

#[tokio::test]
async fn searches_many_documents() {
    let node = LargeNode::new().await;
    let graph = node.test.context.graph_handle.as_ref().unwrap();
    graph.flush_search_updates().await.expect("the index is up");
    let context = &node.test.context;
    let open = node.record(OPEN).graph_iri;
    for group_id in [None, Some(node.group_id)] {
        let query = ("nightjar".to_string(), 10);
        let search =
            LocalSearchOperation::new((TEST_REALM_ID, None), (None, group_id), query, None);
        let hits = drive(search, context).await.expect("the search answers");
        let hits: Vec<_> = hits.into_iter().map(|hit| hit.graph_iri).collect();
        assert_eq!(hits, vec![open.clone()], "the private one stays hidden");
    }
    let sparql = "SELECT ?g WHERE { GRAPH ?g { ?g schema:name ?name } }".to_string();
    let query = LocalQueryOperation::new((TEST_REALM_ID, None), None, sparql);
    let results = drive(query, context).await.expect("the query answers");
    let MetadataQueryResults::Solutions(rows) = results else {
        panic!("expected rows");
    };
    let graphs: Vec<_> = rows.iter().map(|row| row["g"].clone()).collect();
    assert_eq!(graphs, vec![format!("<{open}>")]);
}

#[tokio::test]
async fn finds_among_many() {
    let node = LargeNode::new().await;
    let context = &node.test.context;
    for (document, shown) in [(2_400, true), (2_401, false)] {
        let path = format!("datasets/{document}");
        let path = (node.group_id, path.as_str());
        let lookup = LocalPathOperation::new(TEST_REALM_ID, path, None, None);
        let claims = drive(lookup, context).await.expect("the path resolves");
        let ids: Vec<_> = (claims.iter())
            .map(|found| found.claim.document_id.as_ulid())
            .collect();
        assert_eq!(ids, vec![node.record(document).document_id]);
        assert_eq!(claims[0].record.is_some(), shown);
    }
    let counted = drive(RealmDocumentsOperation::new(None), context).await;
    assert_eq!(counted, Ok(Some(DOCUMENTS)));
    let below = ListVisibleRequest {
        path_prefix: Some("datasets/2400".to_string()),
        ..request(None, MetadataListOrder::Created)
    };
    let below = node.list(below).await;
    assert_eq!((numbers(&below), below.next), (vec![2_400], None));
    assert_eq!(below.total_estimate, Some(1));
}
