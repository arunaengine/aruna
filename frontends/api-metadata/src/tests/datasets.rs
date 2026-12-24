//! Builds a bucket and datasets on a metadata test node: a dataset whose root names data
//! links as parts, by default one Dataset-typed link.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use crate::auth::RealmAuth;
use crate::error::JsonBody;
use crate::metadata::model::{CreateMetadataRequest, CreateRoCrateRequest};
use crate::routes::metadata::documents::create_metadata_document;
use crate::server::state::ServerState;
use crate::tests::distributed::{bucket_info, write};
use crate::tests::metadata_fixtures::drain_metadata_background;
use crate::tests::metadata_state::TestState;
use aruna_core::keyspaces::S3_BUCKET_KEYSPACE;
use aruna_core::structs::identity::auth::AuthContext;
use axum::extract::State;
use axum::{Extension, Json};
use serde_json::{Value, json};
use std::sync::Arc;
use ulid::Ulid;

/// An ordinary bucket of the node's group.
pub async fn store_bucket(test: &TestState, bucket: &str) {
    let info = bucket_info(test.group_id, None);
    let key = bucket.as_bytes().to_vec();
    write(
        &test.state,
        S3_BUCKET_KEYSPACE,
        key,
        info.to_bytes().unwrap(),
    )
    .await;
}

/// A dataset at `path` whose root names `link` as a part, with the link postings written.
pub async fn describe(test: &TestState, path: &str, public: bool, link: &str) -> Ulid {
    describe_parts(test, path, public, &[(link, "Dataset")]).await
}

/// A dataset at `path` whose root names each `(id, type)` of `parts` as a part.
pub async fn describe_parts(
    test: &TestState,
    path: &str,
    public: bool,
    parts: &[(&str, &str)],
) -> Ulid {
    let entities = (parts.iter())
        .map(|(id, kind)| json!({ "@id": id, "@type": kind }))
        .collect();
    let owner = (&test.state, &test.auth, test.group_id);
    describe_entities(owner, path, public, entities).await
}

/// A dataset of a node's group at `path` whose root names each of `entities` as a part.
pub async fn describe_entities(
    owner: (&Arc<ServerState>, &AuthContext, Ulid),
    path: &str,
    public: bool,
    entities: Vec<Value>,
) -> Ulid {
    let ids: Vec<_> = (entities.iter())
        .map(|entity| json!({ "@id": entity["@id"] }))
        .collect();
    let mut graph = vec![
        json!({
            "@id": "ro-crate-metadata.json",
            "@type": "CreativeWork",
            "conformsTo": { "@id": "https://w3id.org/ro/crate/1.2" },
            "about": { "@id": "urn:aruna-test:described" }
        }),
        json!({
            "@id": "urn:aruna-test:described",
            "@type": "Dataset",
            "name": "Described data",
            "description": "Names one data link as a part",
            "datePublished": "2026-01-01",
            "license": { "@id": "https://creativecommons.org/licenses/by/4.0/" },
            "hasPart": ids
        }),
    ];
    graph.extend(entities);
    let rocrate = json!({ "@context": "https://w3id.org/ro/crate/1.2/context", "@graph": graph });
    store_document(owner, path, public, rocrate).await
}

async fn store_document(
    (state, auth, group_id): (&Arc<ServerState>, &AuthContext, Ulid),
    path: &str,
    public: bool,
    rocrate: Value,
) -> Ulid {
    let (_, Json(created)) = create_metadata_document(
        State(state.clone()),
        RealmAuth(auth.clone()),
        Extension(None),
        JsonBody(CreateMetadataRequest::RoCrate(CreateRoCrateRequest {
            group_id: group_id.to_string(),
            path: path.to_string(),
            public,
            rocrate,
            message: None,
            storage_location: None,
        })),
    )
    .await
    .unwrap();
    drain_metadata_background(state).await;
    Ulid::from_string(&created.summary.document_id).unwrap()
}
