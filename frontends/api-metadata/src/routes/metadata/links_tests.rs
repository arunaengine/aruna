//! Tests the data link routes: which datasets link an identifier, a folder or a file, the
//! datasets a file is part of and the bucket a part resolves to.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::*;
use crate::auth::RealmAuth;
use crate::tests::datasets::{describe, store_bucket};
use crate::tests::metadata_state::{TestState, setup_state};
use aruna_core::structs::storage::data::link::LinkScope;
use aruna_core::user::id::UserId;

const BUCKET: &str = "reads";

fn scope(test: &TestState) -> LinkScope {
    LinkScope::Node {
        realm_id: test.state.get_realm_id(),
        node_id: test.state.get_node_id(),
        bucket: BUCKET.to_string(),
    }
}

fn folder(test: &TestState, prefix: &str) -> String {
    scope(test).link(prefix).to_id()
}

fn stranger(test: &TestState) -> AuthContext {
    AuthContext {
        user_id: UserId::local(Ulid::from_bytes([60; 16]), test.state.get_realm_id()),
        realm_id: test.state.get_realm_id(),
        path_restrictions: None,
        session: None,
    }
}

fn bucket_params(key: Option<&str>, prefix: Option<&str>, parts_only: bool) -> BucketLinksParams {
    BucketLinksParams {
        key: key.map(str::to_string),
        version_id: None,
        prefix: prefix.map(str::to_string),
        parts_only,
        after: None,
        limit: None,
    }
}

async fn bucket(
    test: &TestState,
    auth: &AuthContext,
    name: &str,
    params: BucketLinksParams,
) -> ServerResult<DataLinksResponse> {
    bucket_links(
        State(test.state.clone()),
        RealmAuth(auth.clone()),
        Extension(None),
        HeaderMap::new(),
        Path(name.to_string()),
        RawQuery(None),
        Query(params),
    )
    .await
    .map(|Json(response)| response)
}

async fn by_id(test: &TestState, id: &str, parts_only: bool) -> ServerResult<DataLinksResponse> {
    data_links(
        State(test.state.clone()),
        RealmAuth(test.auth.clone()),
        Extension(None),
        Query(DataLinksParams {
            id: id.to_string(),
            parts_only,
            after: None,
            limit: Some(500),
        }),
    )
    .await
    .map(|Json(response)| response)
}

#[tokio::test]
async fn finds_linking_datasets() {
    let test = setup_state().await;
    store_bucket(&test, BUCKET).await;
    let raw = folder(&test, "raw/");
    let dataset = describe(&test, "datasets/reads", true, &raw).await;

    let found = by_id(&test, &format!(" {raw} "), false).await.unwrap();
    assert_eq!(found.documents.len(), 1);
    let document = &found.documents[0];
    assert_eq!(document.document_id, dataset.to_string());
    assert_eq!(document.title.as_deref(), Some("Described data"));
    assert!(document.links.iter().any(|hit| hit.id == raw && hit.part));
    assert!(found.next_after.is_none());
    assert!(!found.hidden_references_exist);

    let other = by_id(&test, &folder(&test, "other/"), true).await.unwrap();
    assert!(other.documents.is_empty());
    let hash = format!("https://w3id.org/aruna/data/{}", hex::encode([9u8; 32]));
    assert!(
        by_id(&test, &hash, false)
            .await
            .unwrap()
            .documents
            .is_empty()
    );
    let unknown = by_id(&test, "https://example.org/other", false).await;
    assert!(matches!(unknown, Err(ServerError::BadRequestReason(_))));
}

#[tokio::test]
async fn links_by_folder() {
    let test = setup_state().await;
    store_bucket(&test, BUCKET).await;
    let dataset = describe(&test, "datasets/reads", true, &folder(&test, "raw/")).await;
    let root = describe(&test, "datasets/all", true, &folder(&test, "")).await;

    let raw = bucket(
        &test,
        &test.auth,
        BUCKET,
        bucket_params(None, Some("raw/"), false),
    )
    .await;
    let ids: Vec<_> = raw
        .unwrap()
        .documents
        .into_iter()
        .map(|d| d.document_id)
        .collect();
    assert_eq!(ids, vec![dataset.to_string()]);
    let whole = bucket(
        &test,
        &test.auth,
        BUCKET,
        bucket_params(None, Some(""), true),
    )
    .await;
    let ids: Vec<_> = whole
        .unwrap()
        .documents
        .into_iter()
        .map(|d| d.document_id)
        .collect();
    assert_eq!(ids, vec![root.to_string()]);

    // A file is covered by every linked part above it, never by a sibling folder.
    let file = bucket(
        &test,
        &test.auth,
        BUCKET,
        bucket_params(Some("raw/a.fq"), None, true),
    )
    .await
    .unwrap();
    let ids: Vec<_> = file
        .documents
        .iter()
        .map(|d| d.document_id.clone())
        .collect();
    assert!(ids.contains(&dataset.to_string()));
    assert!(ids.contains(&root.to_string()));
    let sibling = bucket(
        &test,
        &test.auth,
        BUCKET,
        bucket_params(Some("tmp/b.fq"), None, true),
    )
    .await
    .unwrap();
    let ids: Vec<_> = sibling
        .documents
        .iter()
        .map(|d| d.document_id.clone())
        .collect();
    assert_eq!(ids, vec![root.to_string()]);
}

#[tokio::test]
async fn coordinator_names_links() {
    // A copy may be behind, so the coordinator of the key's range answers for a file. While it
    // cannot, this member answers from its own rows and says that links may be missing.
    use crate::tests::distributed::{
        BUCKET, CLOSED_API, PEER, mock_peer, node_id, node_state, publish_api, replicate, write,
    };
    use aruna_core::keyspaces::REALM_CONFIG_KEYSPACE;
    use aruna_core::structs::identity::auth::Actor;
    use aruna_core::structs::identity::realm::{RealmConfigDocument, RealmNode, RealmNodeKind};
    use aruna_ops_identity::realm::announce_presence::{
        AnnouncePresenceConfig, AnnouncePresenceOperation,
    };
    use axum::http::StatusCode;
    let node = node_state().await;
    // The peer keeps no datasets, so its absence leaves the list complete.
    let (realm_id, local) = (node.state.get_realm_id(), node.state.get_node_id());
    let mut config = RealmConfigDocument::default_for_realm(realm_id, Vec::new());
    config.nodes = vec![RealmNode {
        node_id: local.to_string(),
        kind: RealmNodeKind::Server,
    }];
    let actor = Actor {
        node_id: local,
        user_id: node.owner.user_id,
        realm_id,
    };
    let (key, row) = (
        realm_id.as_bytes().to_vec(),
        config.to_bytes(&actor).unwrap(),
    );
    write(&node.state, REALM_CONFIG_KEYSPACE, key, row).await;
    let announce = AnnouncePresenceOperation::new(AnnouncePresenceConfig {
        realm_id,
        node_id: local,
        schedule_refresh: false,
    });
    drive(announce, node.state.get_ctx().as_ref())
        .await
        .unwrap();
    let ask = |parts_only| {
        bucket_links(
            State(node.state.clone()),
            RealmAuth(node.owner.clone()),
            Extension(Some(ValidatedBearer::new_for_test("caller-token"))),
            HeaderMap::new(),
            Path(BUCKET.to_string()),
            RawQuery(Some("key=raw%2Fa".to_string())),
            Query(bucket_params(Some("raw/a"), None, parts_only)),
        )
    };
    let ordinary = ask(false).await.unwrap();
    assert!(ordinary.complete);
    replicate(&node.state, node.group_id, BUCKET).await;
    let peer = mock_peer(StatusCode::OK, &example().to_string()).await;
    publish_api(&node.state, node_id(PEER), &peer.url).await;
    let answer = ask(false).await.unwrap();
    assert_eq!(answer.documents.len(), 1);
    assert_eq!(
        *peer.paths.lock().unwrap(),
        vec![format!(
            "/api/v1/data/buckets/{BUCKET}/datasets?key=raw%2Fa"
        )]
    );
    publish_api(&node.state, node_id(PEER), CLOSED_API).await;
    let alone = ask(false).await.unwrap();
    assert!(alone.documents.is_empty() && !alone.complete);
    assert!(ask(true).await.unwrap().complete);
}

#[tokio::test]
async fn bucket_links_refused() {
    let test = setup_state().await;
    store_bucket(&test, BUCKET).await;
    let both = bucket(
        &test,
        &test.auth,
        BUCKET,
        bucket_params(Some("a"), Some("b"), false),
    )
    .await;
    assert!(matches!(both, Err(ServerError::BadRequestReason(_))));
    let neither = bucket(&test, &test.auth, BUCKET, bucket_params(None, None, false)).await;
    assert!(matches!(neither, Err(ServerError::BadRequestReason(_))));
    let other = stranger(&test);
    let by_key = bucket(&test, &other, BUCKET, bucket_params(Some("a"), None, false)).await;
    assert!(matches!(by_key, Err(ServerError::Forbidden)));
    let by_prefix = bucket(&test, &other, BUCKET, bucket_params(None, Some(""), false)).await;
    assert!(matches!(by_prefix, Err(ServerError::Forbidden)));
    let absent = bucket(
        &test,
        &test.auth,
        "absent",
        bucket_params(None, Some(""), false),
    )
    .await;
    assert!(matches!(absent, Err(ServerError::NotFound)));
}

async fn part_of_file(
    test: &TestState,
    auth: &AuthContext,
    name: &str,
    key: &str,
) -> ServerResult<PartOfResponse> {
    file_part_of(
        State(test.state.clone()),
        RealmAuth(auth.clone()),
        Extension(None),
        Path(name.to_string()),
        Query(PartOfParams {
            key: key.to_string(),
        }),
    )
    .await
    .map(|Json(response)| response)
}

#[tokio::test]
async fn file_names_datasets() {
    let test = setup_state().await;
    store_bucket(&test, BUCKET).await;
    let raw = folder(&test, "raw/");
    let dataset = describe(&test, "datasets/reads", true, &raw).await;

    let inside = part_of_file(&test, &test.auth, BUCKET, "raw/a b.fq")
        .await
        .unwrap();
    assert_eq!(inside.datasets.len(), 1);
    assert_eq!(inside.datasets[0].document_id, dataset.to_string());
    assert_eq!(inside.datasets[0].part_ids, vec![raw]);
    assert!(!inside.more);
    assert_eq!(
        inside.more_datasets,
        format!("/api/v1/data/buckets/{BUCKET}/datasets?key=raw%2Fa+b.fq&parts_only=true")
    );
    let outside = part_of_file(&test, &test.auth, BUCKET, "tmp/a.fq")
        .await
        .unwrap();
    assert!(outside.datasets.is_empty());
    let denied = part_of_file(&test, &stranger(&test), BUCKET, "raw/a.fq").await;
    assert!(matches!(denied, Err(ServerError::Forbidden)));
    let absent = part_of_file(&test, &test.auth, "absent", "raw/a.fq").await;
    assert!(matches!(absent, Err(ServerError::NotFound)));
}

async fn target_of(test: &TestState, id: &str) -> ServerResult<PartTargetResponse> {
    part_target(
        State(test.state.clone()),
        Extension(Some(test.auth.clone())),
        Query(PartTargetParams { id: id.to_string() }),
    )
    .await
    .map(|Json(response)| response)
}

#[tokio::test]
async fn parts_resolve_buckets() {
    let test = setup_state().await;
    store_bucket(&test, BUCKET).await;
    let raw = folder(&test, "raw/");
    let part = target_of(&test, &raw).await.unwrap();
    assert_eq!(part.id, raw);
    assert_eq!(part.bucket.as_deref(), Some(BUCKET));
    assert_eq!(part.prefix, "raw/");
    assert_eq!(part.node_id, Some(test.state.get_node_id().to_string()));
    assert!(part.set_id.is_none());
    assert!(part.held_here);

    let remote = LinkScope::Node {
        realm_id: test.state.get_realm_id(),
        node_id: iroh::SecretKey::from_bytes(&[61; 32]).public(),
        bucket: BUCKET.to_string(),
    };
    let elsewhere = target_of(&test, &remote.link("").to_id()).await.unwrap();
    assert!(!elsewhere.held_here);

    let set = LinkScope::Set {
        realm_id: test.state.get_realm_id(),
        set_id: Ulid::from_bytes([62; 16]),
    };
    let unknown = target_of(&test, &set.link("x/").to_id()).await.unwrap();
    assert_eq!(unknown.set_id, Some(Ulid::from_bytes([62; 16]).to_string()));
    assert!(unknown.bucket.is_none());
    assert!(!unknown.held_here);

    let version = format!("https://w3id.org/aruna/data/{}", hex::encode([9u8; 32]));
    assert!(matches!(
        target_of(&test, &version).await,
        Err(ServerError::BadRequestReason(_))
    ));
}

#[tokio::test]
async fn confirms_hidden_dataset() {
    // Only the named dataset a caller may not read is confirmed, by id and without its metadata.
    use aruna_ops_data::metadata::api::links::local::LinksLocalOperation;
    let test = setup_state().await;
    store_bucket(&test, BUCKET).await;
    let raw = folder(&test, "raw/");
    let dataset = describe(&test, "datasets/private", false, &raw).await;
    let request = |confirm| LinkNodeRequest {
        queries: vec![LinkQuery::Exact(DataLink::parse(&raw).unwrap())],
        parts_only: true,
        after: None,
        limit: 10,
        confirm,
    };
    let context = test.state.get_ctx();
    let realm_id = test.state.get_realm_id();
    let other = stranger(&test);
    let links_local = |auth: &AuthContext, request: LinkNodeRequest| {
        let links = LinksLocalOperation::new(realm_id, Some(auth.clone()), request);
        aruna_runner::driver::drive(links, context.as_ref())
    };

    let named = links_local(&other, request(Some(dataset))).await.unwrap();
    assert!(named.documents.is_empty());
    assert!(named.hidden && named.confirmed);
    let unrelated = Some(Ulid::from_bytes([61; 16]));
    let page = links_local(&other, request(unrelated)).await.unwrap();
    assert!(page.hidden && !page.confirmed);
    let reader = links_local(&test.auth, request(Some(dataset)))
        .await
        .unwrap();
    assert_eq!(reader.documents.len(), 1);
    assert!(!reader.confirmed);
}

async fn signed_out_target(test: &TestState, id: &str) -> ServerResult<PartTargetResponse> {
    part_target(
        State(test.state.clone()),
        Extension(None),
        Query(PartTargetParams { id: id.to_string() }),
    )
    .await
    .map(|Json(response)| response)
}

#[tokio::test]
async fn signed_out_parts() {
    // Signed out, a part resolves only where a public role grants READ on it; a private, an
    // absent bucket and an unknown set answer 401 alike.
    use crate::tests::distributed::{PEER, distribute, node_id};
    use crate::tests::routes::open_paths;
    use aruna_core::structs::identity::auth::Actor;
    let test = setup_state().await;
    let realm_id = test.state.get_realm_id();
    store_bucket(&test, BUCKET).await;
    let set = distribute(&test.state, test.group_id, "spread").await;
    let spread = LinkScope::Set {
        realm_id,
        set_id: set.set_id(),
    };
    let unknown = LinkScope::Set {
        realm_id,
        set_id: Ulid::from_bytes([62; 16]),
    };
    let absent = LinkScope::Node {
        realm_id,
        node_id: test.state.get_node_id(),
        bucket: "absent".to_string(),
    };
    let (part, raw) = (spread.link("open/").to_id(), folder(&test, "raw/"));
    let hidden = [unknown.link("open/").to_id(), absent.link("raw/").to_id()];
    for id in [&part, &raw].into_iter().chain(&hidden) {
        let refused = signed_out_target(&test, id).await;
        assert!(matches!(refused, Err(ServerError::Unauthorized)), "{id}");
    }

    let actor = Actor {
        node_id: test.state.get_node_id(),
        user_id: test.auth.user_id,
        realm_id,
    };
    // The set grants READ on its other member only, as a node outside the set sees it.
    let peer = object_permission_path(realm_id, test.group_id, node_id(PEER), "spread", "open/**");
    let local = test.state.get_node_id();
    let raw_path = object_permission_path(realm_id, test.group_id, local, BUCKET, "raw/**");
    open_paths(
        &test.state.get_ctx(),
        &actor,
        test.group_id,
        &[peer, raw_path],
    )
    .await;
    let resolved = signed_out_target(&test, &part).await.unwrap();
    assert_eq!(resolved.bucket.as_deref(), Some("spread"));
    assert_eq!(resolved.prefix, "open/");
    let folder = signed_out_target(&test, &raw).await.unwrap();
    assert!(folder.held_here);
    for id in &hidden {
        let refused = signed_out_target(&test, id).await;
        assert!(matches!(refused, Err(ServerError::Unauthorized)), "{id}");
    }
}

#[tokio::test]
async fn anonymous_remote_part() {
    // Signed out, a part of another node's bucket resolves as that node answers, since only
    // it knows the bucket's group and roles; its refusal stays a refusal.
    use crate::tests::distributed::{PEER, mock_peer, node_id, publish_api};
    use axum::http::StatusCode;
    let test = setup_state().await;
    let scope = LinkScope::Node {
        realm_id: test.state.get_realm_id(),
        node_id: node_id(PEER),
        bucket: "remote".to_string(),
    };
    let id = scope.link("open/").to_id();
    let answer = serde_json::json!({
        "id": id, "bucket": "remote", "prefix": "open/", "set_id": null,
        "node_id": node_id(PEER).to_string(), "held_here": true
    });
    let peer = mock_peer(StatusCode::OK, &answer.to_string()).await;
    publish_api(&test.state, node_id(PEER), &peer.url).await;
    let resolved = signed_out_target(&test, &id).await.unwrap();
    assert_eq!(resolved.bucket.as_deref(), Some("remote"));
    assert!(!resolved.held_here);
    assert_eq!(peer.paths.lock().unwrap().len(), 1);

    let closed = mock_peer(StatusCode::UNAUTHORIZED, r#"{"error":"unauthorized"}"#).await;
    publish_api(&test.state, node_id(PEER), &closed.url).await;
    let refused = signed_out_target(&test, &id).await;
    assert!(
        matches!(refused, Err(ServerError::Unauthorized)),
        "{refused:?}"
    );
}

#[tokio::test]
async fn hides_private_cursor() {
    // Private datasets never leak their ULIDs via next_after, and non-part rows never hide
    // a real linked part from file_part_of.
    use crate::tests::datasets::describe_parts;
    let test = setup_state().await;
    store_bucket(&test, BUCKET).await;
    let raw = folder(&test, "raw/");
    let hidden1 = describe(&test, "datasets/private-1", false, &raw).await;
    let hidden2 = describe(&test, "datasets/private-2", false, &raw).await;
    let other = stranger(&test);
    let first = data_links(
        State(test.state.clone()),
        RealmAuth(other.clone()),
        Extension(None),
        Query(DataLinksParams {
            id: raw.clone(),
            parts_only: false,
            after: None,
            limit: Some(1),
        }),
    )
    .await
    .unwrap()
    .0;
    assert!(first.documents.is_empty());
    assert!(first.next_after.is_none());
    assert!(first.hidden_references_exist);
    // Without a network only the look for other nodes fails; the page itself is not cut.
    assert_eq!((first.nodes_failed, first.pending_materializations), (1, 0));

    let visible = describe(&test, "datasets/public", true, &raw).await;
    let second = data_links(
        State(test.state.clone()),
        RealmAuth(other),
        Extension(None),
        Query(DataLinksParams {
            id: raw.clone(),
            parts_only: false,
            after: None,
            limit: Some(1),
        }),
    )
    .await
    .unwrap()
    .0;
    assert_eq!(second.documents.len(), 1);
    assert_eq!(second.documents[0].document_id, visible.to_string());
    assert!(second.next_after.is_none());
    assert!(second.hidden_references_exist);
    assert_ne!(visible, hidden1);
    assert_ne!(visible, hidden2);

    let part_folder = folder(&test, "part/");
    for index in 0..10 {
        describe_parts(
            &test,
            &format!("datasets/file-{index}"),
            true,
            &[(&part_folder, "File")],
        )
        .await;
    }
    let real_part = describe(&test, "datasets/real-part", true, &part_folder).await;
    let found = part_of_file(&test, &test.auth, BUCKET, "part/a.fq")
        .await
        .unwrap();
    assert_eq!(found.datasets.len(), 1);
    assert_eq!(found.datasets[0].document_id, real_part.to_string());
    assert!(!found.more);
}

#[tokio::test]
async fn pages_visible_datasets() {
    // Visible datasets still page cleanly by document id, and invalid cursors answer 400.
    let test = setup_state().await;
    store_bucket(&test, BUCKET).await;
    let raw = folder(&test, "raw/");
    let a = describe(&test, "datasets/one", true, &raw).await;
    let b = describe(&test, "datasets/two", true, &raw).await;
    let (first_doc, second_doc) = if a < b { (a, b) } else { (b, a) };
    let page1 = data_links(
        State(test.state.clone()),
        RealmAuth(test.auth.clone()),
        Extension(None),
        Query(DataLinksParams {
            id: raw.clone(),
            parts_only: false,
            after: None,
            limit: Some(1),
        }),
    )
    .await
    .unwrap()
    .0;
    assert_eq!(page1.documents.len(), 1);
    assert_eq!(page1.documents[0].document_id, first_doc.to_string());
    assert_eq!(
        page1.next_after.as_deref(),
        Some(first_doc.to_string().as_str())
    );

    let page2 = data_links(
        State(test.state.clone()),
        RealmAuth(test.auth.clone()),
        Extension(None),
        Query(DataLinksParams {
            id: raw.clone(),
            parts_only: false,
            after: page1.next_after,
            limit: Some(1),
        }),
    )
    .await
    .unwrap()
    .0;
    assert_eq!(page2.documents.len(), 1);
    assert_eq!(page2.documents[0].document_id, second_doc.to_string());
    assert!(page2.next_after.is_none());

    let bad = data_links(
        State(test.state.clone()),
        RealmAuth(test.auth.clone()),
        Extension(None),
        Query(DataLinksParams {
            id: raw,
            parts_only: false,
            after: Some("not-a-cursor".to_string()),
            limit: Some(1),
        }),
    )
    .await;
    assert!(matches!(bad, Err(ServerError::BadRequestMessage(_))));
}
