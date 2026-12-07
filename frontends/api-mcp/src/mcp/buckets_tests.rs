//! Tests the bucket tools: creation, usage and metadata reads, and the Iceberg summaries.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::*;
use crate::mcp::caller;
use crate::tests::distributed::node_state;

// A created bucket reads back empty; the same name again and a stranger are refused.
#[tokio::test]
async fn creates_and_reads() {
    let node = node_state().await;
    let server = McpServer::new(node.state.clone());
    let create = CreateBucketInput {
        group_id: node.group_id.to_string(),
        name: "fresh-bucket".to_string(),
        node_id: None,
    };
    let owner = || Extension(caller(&node.owner));
    let created = server.create_bucket(owner(), Parameters(create.clone()));
    let created = created.await.unwrap().0.0;
    assert_eq!(created["bucket"], "fresh-bucket");
    assert_eq!(created["node_id"], node.state.get_node_id().to_string());
    let again = server.create_bucket(owner(), Parameters(create.clone()));
    let again = crate::mcp::refused(again.await).structured_content.unwrap();
    assert_eq!(again["code"], "Conflict", "{again}");
    let stranger = Extension(caller(&node.stranger));
    let refused = CreateBucketInput {
        name: "other-bucket".to_string(),
        ..create
    };
    assert!(
        server
            .create_bucket(stranger, Parameters(refused))
            .await
            .is_err()
    );

    let read = BucketInput {
        bucket: "fresh-bucket".to_string(),
        node_id: None,
    };
    let usage = server.get_bucket_usage(owner(), Parameters(read.clone()));
    let usage = usage.await.unwrap().0.0;
    assert_eq!(usage["objects"], 0, "{usage}");
    let metadata = server.get_bucket_metadata(owner(), Parameters(read));
    let metadata = metadata.await.unwrap().0.0;
    assert_eq!(metadata["bucket"], "fresh-bucket", "{metadata}");
}

#[test]
fn table_summary_current() {
    let input = TableInput {
        bucket: "sensors".to_string(),
        namespace: "lab".to_string(),
        table: "samples".to_string(),
        node_id: None,
    };
    let loaded = json!({
        "metadata-location": "s3://sensors/_tables/lab/samples/m.json",
        "metadata": {
            "format-version": 2,
            "current-schema-id": 1,
            "schemas": [
                {"schema-id": 0, "fields": []},
                {"schema-id": 1, "fields": [{"id": 1, "name": "id", "type": "long"}]}
            ],
            "default-spec-id": 0,
            "partition-specs": [{"spec-id": 0, "fields": []}]
        }
    });
    let summary = table_summary(&input, &loaded);
    assert_eq!(summary["schema"]["fields"][0]["name"], "id");
    assert_eq!(summary["partition_spec"]["spec-id"], 0);
    assert_eq!(summary["format_version"], 2);

    let tables = TablesInput {
        bucket: "sensors".to_string(),
        namespace: None,
        cursor: None,
        node_id: None,
    };
    let page = json!({"namespaces": [["lab"], ["raw"]], "next-page-token": "t"});
    let listed = listing(&tables, &page);
    assert_eq!(listed["namespaces"], json!(["lab", "raw"]));
    assert_eq!(listed["next_cursor"], "t");
}
