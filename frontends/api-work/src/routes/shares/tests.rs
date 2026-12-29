//! Tests share links end to end on one node: owner routes, opening, listing, tickets,
//! downloads and uploads, each acting as the creator inside the link's scope.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::visit::{
    DownloadQuery, OpenShareRequest, TicketRequest, UploadQuery, VisitListQuery, create_ticket,
    download_file, list_files, open_share, upload_file,
};
use super::*;
use crate::auth::UnrestrictedAuth;
use crate::lookup::bucket_info;
use crate::routes::storage::writes::{WriteObjectInput, store_text};
use crate::tests::distributed::{BUCKET, Node, node_state};
use aruna_core::structs::identity::auth::{PathRestriction, Permission, SessionRef};
use axum::body::{Body, to_bytes};
use axum::extract::ConnectInfo;
use axum::http::{HeaderMap, HeaderValue, header};
use axum::response::IntoResponse;
use std::net::SocketAddr;

fn peer() -> ConnectInfo<SocketAddr> {
    ConnectInfo("192.0.2.77:4000".parse().unwrap())
}

fn share_headers(token: &str) -> HeaderMap {
    let mut headers = HeaderMap::new();
    let value = HeaderValue::from_str(&format!("Share {token}")).unwrap();
    headers.insert(header::AUTHORIZATION, value);
    headers
}

fn code(error: ServerError) -> &'static str {
    match error {
        ServerError::Refused(_, code, _) => code,
        ServerError::Forbidden => "forbidden",
        ServerError::NotFound => "not_found",
        ServerError::BadRequestReason(_) => "bad_request",
        other => panic!("unexpected error {other:?}"),
    }
}

async fn put_text(node: &Node, key: &str, text: &str) {
    let info = bucket_info(&node.state, BUCKET).await.unwrap();
    let input = WriteObjectInput {
        node_id: None,
        bucket: BUCKET.to_string(),
        key: key.to_string(),
        text: text.to_string(),
        content_type: None,
    };
    store_text(&node.state, &node.owner, &info, input, Default::default())
        .await
        .unwrap();
}

// A range that moves away during an upload answers like an unreachable one: a visitor learns
// neither its node nor its bucket's id.
#[test]
fn refusal_hides_members() {
    use aruna_ops_data::distribution::guard::GuardError;
    use aruna_ops_data::s3::object::put::PutObjectError;
    use aruna_ops_data::s3::purge_fence::PurgeFenceError;
    let moved = || GuardError::NotCoordinator {
        set_id: Ulid::from_bytes([1; 16]),
        range_id: Ulid::from_bytes([2; 16]),
        node_id: iroh::SecretKey::from_bytes(&[3; 32]).public(),
    };
    for error in [
        PutObjectError::Distribution(moved()),
        PurgeFenceError::Distribution(moved()).into(),
    ] {
        assert_eq!(
            code(super::relay::store_refusal(error)),
            "range_unavailable"
        );
    }
}

fn folder_request(prefix: &str, mode: ShareModeBody) -> CreateShareRequest {
    CreateShareRequest {
        target: ShareTargetBody::Folder {
            bucket: BUCKET.to_string(),
            prefix: prefix.to_string(),
        },
        mode,
        label: "for reviewers".to_string(),
        expires_at: None,
        password: None,
    }
}

async fn create(
    node: &Node,
    auth: &AuthContext,
    request: CreateShareRequest,
) -> ServerResult<ShareDetails> {
    create_share(
        State(node.state.clone()),
        UnrestrictedAuth(crate::auth::require_unrestricted_auth(
            &node.state,
            Some(auth.clone()),
        )?),
        JsonBody(request),
    )
    .await
    .map(|(_, Json(details))| details)
}

async fn open(node: &Node, token: &str, password: Option<&str>) -> ServerResult<String> {
    let request = OpenShareRequest {
        password: password.map(str::to_string),
    };
    open_share(
        State(node.state.clone()),
        peer(),
        share_headers(token),
        Some(Json(request)),
    )
    .await
    .map(|Json(opened)| opened.visit_token)
}

async fn list(node: &Node, visit: &str, prefix: &str) -> ServerResult<Vec<String>> {
    let query = VisitListQuery {
        prefix: Some(prefix.to_string()),
        ..Default::default()
    };
    let Json(page) = list_files(
        State(node.state.clone()),
        share_headers(visit),
        Query(query),
    )
    .await?;
    Ok(page
        .files
        .into_iter()
        .map(|file| file.name)
        .chain(page.folders)
        .collect())
}

async fn download(node: &Node, visit: &str, name: &str) -> ServerResult<(String, Vec<u8>)> {
    let request = TicketRequest {
        name: name.to_string(),
    };
    let Json(ticket) = create_ticket(
        State(node.state.clone()),
        share_headers(visit),
        JsonBody(request),
    )
    .await?;
    let ticket = ticket.path.split_once("ticket=").unwrap().1.to_string();
    let bytes = fetch(node, &ticket).await?;
    Ok((ticket, bytes))
}

async fn fetch(node: &Node, ticket: &str) -> ServerResult<Vec<u8>> {
    let response = download_file(
        State(node.state.clone()),
        peer(),
        HeaderMap::new(),
        Query(DownloadQuery {
            ticket: ticket.to_string(),
        }),
    )
    .await?;
    let disposition = response.headers()[header::CONTENT_DISPOSITION].clone();
    assert!(disposition.to_str().unwrap().starts_with("attachment"));
    Ok(to_bytes(response.into_body(), usize::MAX)
        .await
        .unwrap()
        .to_vec())
}

async fn upload(node: &Node, visit: &str, name: &str, text: &str) -> ServerResult<String> {
    upload_file(
        State(node.state.clone()),
        peer(),
        share_headers(visit),
        Query(UploadQuery {
            name: name.to_string(),
        }),
        Body::from(text.to_string()),
    )
    .await
    .map(|(_, Json(uploaded))| uploaded.name)
}

#[tokio::test]
async fn owner_manages_links() {
    let node = node_state().await;
    let created = create(
        &node,
        &node.owner,
        folder_request("shared/", ShareModeBody::Read),
    )
    .await
    .unwrap();
    assert_eq!(created.share.status, ShareStatus::Active);
    let Json(listed) = list_shares(
        State(node.state.clone()),
        UnrestrictedAuth(node.owner.clone()),
        axum::extract::Query(Default::default()),
    )
    .await
    .unwrap();
    assert_eq!(listed.shares.len(), 1);
    let Json(again) = get_share(
        State(node.state.clone()),
        UnrestrictedAuth(node.owner.clone()),
        Path(created.share.id.clone()),
    )
    .await
    .unwrap();
    assert_eq!(again.token, created.token);
    // Another user neither reads nor revokes the link.
    let foreign = get_share(
        State(node.state.clone()),
        UnrestrictedAuth(node.stranger.clone()),
        Path(created.share.id.clone()),
    )
    .await;
    assert!(matches!(foreign, Err(ServerError::NotFound)));
    let Json(stranger_list) = list_shares(
        State(node.state.clone()),
        UnrestrictedAuth(node.stranger.clone()),
        axum::extract::Query(Default::default()),
    )
    .await
    .unwrap();
    assert!(stranger_list.shares.is_empty());
    assert!(open(&node, &created.token, None).await.is_ok());
    revoke_share(
        State(node.state.clone()),
        UnrestrictedAuth(node.owner.clone()),
        Path(created.share.id.clone()),
    )
    .await
    .unwrap();
    let error = open(&node, &created.token, None).await.unwrap_err();
    assert_eq!(code(error), "share_unavailable");
}

#[tokio::test]
async fn refuses_bad_creates() {
    let node = node_state().await;
    let request = || folder_request("shared/", ShareModeBody::Read);
    let error = create(&node, &node.stranger, request()).await.unwrap_err();
    assert_eq!(code(error), "forbidden");
    let mut assistant = node.owner.clone();
    assistant.session = Some(SessionRef {
        sid: "s".into(),
        kind: SessionKind::Assistant,
        name: None,
        via: None,
    });
    assert_eq!(
        code(create(&node, &assistant, request()).await.unwrap_err()),
        "forbidden"
    );
    let mut restricted = node.owner.clone();
    restricted.path_restrictions = Some(vec![PathRestriction {
        pattern: "/**".into(),
        permission: Permission::READ,
    }]);
    assert_eq!(
        code(create(&node, &restricted, request()).await.unwrap_err()),
        "forbidden"
    );
    let object = CreateShareRequest {
        target: ShareTargetBody::Object {
            bucket: BUCKET.to_string(),
            key: "a.txt".into(),
        },
        ..folder_request("shared/", ShareModeBody::Upload)
    };
    assert_eq!(
        code(create(&node, &node.owner, object).await.unwrap_err()),
        "bad_request"
    );
    let mut past = request();
    past.expires_at = Some(Utc::now() - chrono::Duration::hours(1));
    assert_eq!(
        code(create(&node, &node.owner, past).await.unwrap_err()),
        "bad_request"
    );
    let mut missing = request();
    missing.target = ShareTargetBody::Bucket {
        bucket: "missing".into(),
    };
    assert_eq!(
        code(create(&node, &node.owner, missing).await.unwrap_err()),
        "not_found"
    );
}

#[tokio::test]
async fn visit_stays_scoped() {
    let node = node_state().await;
    put_text(&node, "shared/a.txt", "alpha").await;
    put_text(&node, "shared/deep/b.txt", "beta").await;
    put_text(&node, "private/c.txt", "gamma").await;
    let link = create(
        &node,
        &node.owner,
        folder_request("shared/", ShareModeBody::Read),
    )
    .await
    .unwrap();
    // The link token only opens; every other route wants a visit token.
    let error = list(&node, &link.token, "").await.unwrap_err();
    assert_eq!(code(error), "share_unavailable");
    let visit = open(&node, &link.token, None).await.unwrap();
    assert_eq!(list(&node, &visit, "").await.unwrap(), ["a.txt", "deep/"]);
    assert_eq!(list(&node, &visit, "deep/").await.unwrap(), ["deep/b.txt"]);
    assert_eq!(
        code(list(&node, &visit, "../").await.unwrap_err()),
        "bad_request"
    );
    let (ticket, bytes) = download(&node, &visit, "a.txt").await.unwrap();
    assert_eq!(bytes, b"alpha");
    // A ticket works once.
    assert_eq!(
        code(fetch(&node, &ticket).await.unwrap_err()),
        "share_unavailable"
    );
    let outside = download(&node, &visit, "../private/c.txt")
        .await
        .unwrap_err();
    assert_eq!(code(outside), "bad_request");
    assert_eq!(
        code(download(&node, &visit, "gone.txt").await.unwrap_err()),
        "not_found"
    );
    let error = upload(&node, &visit, "new.txt", "x").await.unwrap_err();
    assert_eq!(code(error), "read_only");
}

// A link belongs to the bucket it was made for: once another one has its name, the link has ended
// for new visits and for one that goes on, and nothing tells that the new bucket is there. The
// date of the bucket does not count: a dataset or a sync gives it an older one.
#[tokio::test]
async fn later_bucket_ends() {
    use aruna_core::keyspaces::BUCKET_CREATION_KEYSPACE;
    let node = node_state().await;
    put_text(&node, "a.txt", "alpha").await;
    let request = bucket_request(ShareModeBody::ReadUpload);
    let link = create(&node, &node.owner, request).await.unwrap();
    let visit = open(&node, &link.token, None).await.unwrap();
    assert_eq!(list(&node, &visit, "").await.unwrap(), ["a.txt"]);

    let creation = Ulid::from_parts(Ulid::generate().timestamp_ms() + 5_000, 1);
    let (key, row) = (BUCKET.as_bytes().to_vec(), creation.to_bytes().to_vec());
    crate::tests::distributed::write(&node.state, BUCKET_CREATION_KEYSPACE, key, row).await;
    for refused in [
        open(&node, &link.token, None).await.map(drop),
        list(&node, &visit, "").await.map(drop),
        download(&node, &visit, "a.txt").await.map(drop),
        upload(&node, &visit, "b.txt", "x").await.map(drop),
    ] {
        assert_eq!(code(refused.unwrap_err()), "share_unavailable");
    }
}

// The owner's list and the single read say what a visitor gets once the bucket of a link was made
// anew or deleted. A link that expired before keeps that reason.
#[tokio::test]
async fn gone_bucket_listed() {
    use aruna_core::effects::StorageEffect;
    use aruna_core::keyspaces::{
        BUCKET_CREATION_KEYSPACE, S3_BUCKET_KEYSPACE, SHARE_LINK_KEYSPACE,
    };
    let node = node_state().await;
    put_text(&node, "drop/a.txt", "alpha").await;
    let whole = create(&node, &node.owner, bucket_request(ShareModeBody::Read)).await;
    let folder = folder_request("drop/", ShareModeBody::Read);
    let folder = create(&node, &node.owner, folder).await.unwrap();
    let late = folder_request("drop/", ShareModeBody::Read);
    let late = create(&node, &node.owner, late).await.unwrap();
    let read = GetShareOperation::new(late.share.id.parse().unwrap());
    let stored = drive(read, &node.state.get_ctx()).await.unwrap().unwrap();
    let expired = ShareLink {
        expires_at: Some(1),
        ..stored
    };
    let (key, row) = (expired.id.to_bytes().to_vec(), expired.to_bytes().unwrap());
    crate::tests::distributed::write(&node.state, SHARE_LINK_KEYSPACE, key, row).await;
    let (active, ended) = (ShareStatus::Active, ShareStatus::Revoked);
    assert_eq!(whole.unwrap().share.status, active);
    let past = ShareStatus::Expired;
    assert_eq!(statuses(&node).await, [active, active, past]);

    let creation = Ulid::from_parts(Ulid::generate().timestamp_ms() + 5_000, 1);
    let (key, row) = (BUCKET.as_bytes().to_vec(), creation.to_bytes().to_vec());
    crate::tests::distributed::write(&node.state, BUCKET_CREATION_KEYSPACE, key.clone(), row).await;
    let refused = open(&node, &folder.token, None).await.unwrap_err();
    assert_eq!(code(refused), "share_unavailable");
    assert_eq!(statuses(&node).await, [ended, ended, past], "made anew");

    for key_space in [BUCKET_CREATION_KEYSPACE, S3_BUCKET_KEYSPACE] {
        let delete = StorageEffect::Delete {
            key_space,
            key: key.clone().into(),
            txn_id: None,
        };
        let context = node.state.get_ctx();
        context.storage_handle.send_storage_effect(delete).await;
    }
    let refused = open(&node, &folder.token, None).await.unwrap_err();
    assert_eq!(code(refused), "share_unavailable");
    assert_eq!(statuses(&node).await, [ended, ended, past], "deleted");
}

/// The status of each link of the owner, checked to be the same in the read of that link.
async fn statuses(node: &Node) -> Vec<ShareStatus> {
    let owner = || UnrestrictedAuth(node.owner.clone());
    let query = axum::extract::Query(Default::default());
    let Json(mut listed) = list_shares(State(node.state.clone()), owner(), query)
        .await
        .unwrap();
    // Links made in the same millisecond are listed in any order: the expired one goes last.
    (listed.shares).sort_by_key(|share| share.status == ShareStatus::Expired);
    for share in &listed.shares {
        let path = Path(share.id.clone());
        let Json(read) = get_share(State(node.state.clone()), owner(), path)
            .await
            .unwrap();
        assert_eq!(read.share.status, share.status);
    }
    listed.shares.iter().map(|share| share.status).collect()
}

fn bucket_request(mode: ShareModeBody) -> CreateShareRequest {
    CreateShareRequest {
        target: ShareTargetBody::Bucket {
            bucket: BUCKET.to_string(),
        },
        ..folder_request("", mode)
    }
}

// A link to a whole bucket neither lists nor serves the scripts of runs, and takes no upload
// among them; a link to the folder itself shows them.
#[tokio::test]
async fn run_scripts_hidden() {
    let node = node_state().await;
    put_text(&node, ".aruna/scripts/run/script.sh", "secret").await;
    put_text(&node, "table.csv", "1,2").await;
    let request = bucket_request(ShareModeBody::ReadUpload);
    let shared = create(&node, &node.owner, request).await.unwrap();
    let visit = open(&node, &shared.token, None).await.unwrap();
    assert_eq!(list(&node, &visit, "").await.unwrap(), ["table.csv"]);
    for folder in [".aruna/", ".aruna/scripts/", ".aruna/scripts/run/"] {
        let listed = list(&node, &visit, folder).await.unwrap();
        assert!(listed.is_empty(), "{folder}: {listed:?}");
    }
    let script = ".aruna/scripts/run/script.sh";
    let refused = download(&node, &visit, script).await.unwrap_err();
    assert_eq!(code(refused), "not_found");
    let refused = upload(&node, &visit, script, "mine").await.unwrap_err();
    assert_eq!(code(refused), "bad_request");

    let request = folder_request(".aruna/scripts/", ShareModeBody::Read);
    let inside = create(&node, &node.owner, request).await.unwrap();
    let visit = open(&node, &inside.token, None).await.unwrap();
    assert_eq!(
        list(&node, &visit, "run/").await.unwrap(),
        ["run/script.sh"]
    );
    let (_, bytes) = download(&node, &visit, "run/script.sh").await.unwrap();
    assert_eq!(bytes, b"secret");
}

// A user's own files at such paths stay visible beside the scripts, and nothing replaces them.
#[tokio::test]
async fn own_paths_shown() {
    let node = node_state().await;
    let nested = "data/.aruna/scripts/run/script.sh";
    for key in [
        ".aruna/scripts/run/script.sh",
        ".aruna/notes.txt",
        ".aruna-notes",
        nested,
    ] {
        put_text(&node, key, key).await;
    }
    let request = bucket_request(ShareModeBody::ReadUpload);
    let shared = create(&node, &node.owner, request).await.unwrap();
    let visit = open(&node, &shared.token, None).await.unwrap();
    assert_eq!(
        list(&node, &visit, "").await.unwrap(),
        [".aruna-notes", ".aruna/", "data/"]
    );
    let own = list(&node, &visit, ".aruna/").await.unwrap();
    assert_eq!(own, [".aruna/notes.txt"]);
    for key in [".aruna/notes.txt", ".aruna-notes", nested] {
        let (_, bytes) = download(&node, &visit, key).await.unwrap();
        assert_eq!(bytes, key.as_bytes());
    }
    let placed = upload(&node, &visit, ".aruna/notes.txt", "other").await;
    assert_eq!(placed.unwrap(), ".aruna/notes (1).txt");
    let (_, kept) = download(&node, &visit, ".aruna/notes.txt").await.unwrap();
    assert_eq!(kept, b".aruna/notes.txt");
}

#[tokio::test]
async fn password_opens_once() {
    let node = node_state().await;
    let mut request = folder_request("shared/", ShareModeBody::Read);
    request.password = Some("correct horse".into());
    let link = create(&node, &node.owner, request).await.unwrap();
    assert!(link.share.password);
    assert_eq!(
        code(open(&node, &link.token, None).await.unwrap_err()),
        "password_required"
    );
    let wrong = open(&node, &link.token, Some("wrong")).await.unwrap_err();
    assert_eq!(code(wrong), "wrong_password");
    assert!(
        open(&node, &link.token, Some("correct horse"))
            .await
            .is_ok()
    );
    // A forged secret gets the same answer as an unknown link.
    let forged = format!("{}.{}", link.share.id, "A".repeat(43));
    assert_eq!(
        code(open(&node, &forged, None).await.unwrap_err()),
        "share_unavailable"
    );
    let Json(log) = share_log(
        State(node.state.clone()),
        UnrestrictedAuth(node.owner.clone()),
        Path(link.share.id.clone()),
        Query(ShareLogQuery::default()),
    )
    .await
    .unwrap();
    let actions: Vec<_> = log
        .entries
        .iter()
        .map(|entry| entry.action.as_str())
        .collect();
    assert_eq!(actions, ["wrong_password", "open"]);
    assert_eq!(log.entries[0].client.as_deref(), Some("192.0.2.0/24"));
}

// A link does not open while sharing is turned off, so it asks no password and names nothing.
#[tokio::test]
async fn disabled_sharing_closed() {
    use aruna_core::keyspaces::REALM_CONFIG_KEYSPACE;
    use aruna_core::structs::identity::auth::Actor;
    use aruna_core::structs::identity::features::{Feature, FeatureMode};
    use aruna_core::structs::identity::realm::RealmConfigDocument;
    let node = node_state().await;
    let mut request = folder_request("shared/", ShareModeBody::Read);
    request.password = Some("correct horse".into());
    let link = create(&node, &node.owner, request).await.unwrap();
    let realm_id = node.owner.realm_id;
    let mut config = RealmConfigDocument::default_for_realm(realm_id, Vec::new());
    let off = FeatureMode::Scoped {
        default: false,
        groups: Default::default(),
    };
    config.features.insert(Feature::Shares, off);
    let actor = Actor {
        node_id: node.state.get_node_id(),
        user_id: node.owner.user_id,
        realm_id,
    };
    let key = (*realm_id.as_bytes()).into();
    let value = config.to_bytes(&actor).unwrap().into();
    crate::tests::routes::write_doc(&node.state.get_ctx(), REALM_CONFIG_KEYSPACE, key, value).await;
    for password in [None, Some("correct horse")] {
        let error = open(&node, &link.token, password).await.unwrap_err();
        assert_eq!(code(error), "sharing_disabled");
    }
    // A mistyped link answers as it does while sharing is on.
    let (id, secret) = link.token.split_once('.').unwrap();
    let first = if secret.starts_with('A') { 'B' } else { 'A' };
    let mistyped = format!("{id}.{first}{}", &secret[1..]);
    let error = open(&node, &mistyped, None).await.unwrap_err();
    assert_eq!(code(error), "share_unavailable");
}

#[tokio::test]
async fn upload_never_overwrites() {
    let node = node_state().await;
    put_text(&node, "drop/report.txt", "original").await;
    let link = create(
        &node,
        &node.owner,
        folder_request("drop/", ShareModeBody::Upload),
    )
    .await
    .unwrap();
    let visit = open(&node, &link.token, None).await.unwrap();
    assert_eq!(
        upload(&node, &visit, "report.txt", "new").await.unwrap(),
        "report (1).txt"
    );
    assert_eq!(
        upload(&node, &visit, "in/data.csv", "1,2").await.unwrap(),
        "in/data.csv"
    );
    assert_eq!(
        code(upload(&node, &visit, "../x.txt", "x").await.unwrap_err()),
        "bad_request"
    );
    // A file drop shows nothing that is stored.
    assert_eq!(
        code(list(&node, &visit, "").await.unwrap_err()),
        "upload_only"
    );
    let owner_view = folder_request("drop/", ShareModeBody::Read);
    let reader = create(&node, &node.owner, owner_view).await.unwrap();
    let read_visit = open(&node, &reader.token, None).await.unwrap();
    let (_, original) = download(&node, &read_visit, "report.txt").await.unwrap();
    assert_eq!(original, b"original");
    let (_, uploaded) = download(&node, &read_visit, "report (1).txt")
        .await
        .unwrap();
    assert_eq!(uploaded, b"new");
}

/// Lets the node hold datasets, and stores one of its group whose root names `file`.
async fn describe_file(node: &Node, file: serde_json::Value) -> Ulid {
    use aruna_core::keyspaces::REALM_CONFIG_KEYSPACE;
    use aruna_core::structs::identity::auth::Actor;
    use aruna_core::structs::identity::realm::{RealmConfigDocument, RealmNodeKind};
    let (realm_id, node_id) = (node.owner.realm_id, node.state.get_node_id());
    let mut config = RealmConfigDocument::default_for_realm(realm_id, Vec::new());
    config.seed_default_placement();
    config.ensure_node(node_id, RealmNodeKind::Server);
    config.seed_job_control(node_id, 0);
    let actor = Actor {
        node_id,
        user_id: node.owner.user_id,
        realm_id,
    };
    let config = config.to_bytes(&actor).unwrap();
    let key = realm_id.as_bytes().to_vec().into();
    let context = node.state.get_ctx();
    crate::tests::routes::write_doc(&context, REALM_CONFIG_KEYSPACE, key, config.into()).await;
    let owner = (&node.state, &node.owner, node.group_id);
    crate::tests::datasets::describe_entities(owner, "/shared", false, vec![file]).await
}

// A dataset file named by its content and its path is served with that content, also after the
// path holds other bytes.
#[tokio::test]
async fn named_content_served() {
    use super::dataset::{DatasetTicketRequest, dataset_ticket};
    use aruna_core::structs::storage::data::identity::content_id;
    let node = node_state().await;
    put_text(&node, "data/a.csv", "first").await;
    let entity_id = content_id(*blake3::hash(b"first").as_bytes());
    let file = serde_json::json!({
        "@id": entity_id,
        "@type": "File",
        "contentUrl": format!("s3://{BUCKET}/data/a.csv"),
    });
    let document_id = describe_file(&node, file).await;
    let request = CreateShareRequest {
        target: ShareTargetBody::Dataset {
            dataset_id: document_id.to_string(),
        },
        ..folder_request("", ShareModeBody::Read)
    };
    let link = create(&node, &node.owner, request).await.unwrap();
    let visit = open(&node, &link.token, None).await.unwrap();
    let served = async || {
        let request = JsonBody(DatasetTicketRequest {
            entity_id: entity_id.clone(),
            name: None,
        });
        let state = State(node.state.clone());
        let Json(ticket) = dataset_ticket(state, share_headers(&visit), request)
            .await
            .unwrap();
        fetch(&node, ticket.path.split_once("ticket=").unwrap().1)
            .await
            .unwrap()
    };
    assert_eq!(served().await, b"first");
    put_text(&node, "data/a.csv", "second").await;
    assert_eq!(served().await, b"first");
}

/// Gives `user` a role in the node's group with exactly `rules` below the bucket.
async fn grant(node: &Node, user: aruna_core::user::id::UserId, rules: &[(&str, Permission)]) {
    use aruna_core::keyspaces::{AUTH_KEYSPACE, GROUP_KEYSPACE};
    use aruna_core::structs::identity::auth::{Actor, Role};
    use aruna_core::structs::identity::group::{Group, GroupAuthorizationDocument};
    use aruna_core::structs::storage::blob::object_permission_path;
    let (realm, group_id) = (node.owner.realm_id, node.group_id);
    let mut group_auth =
        GroupAuthorizationDocument::default_group_doc(node.owner.user_id, realm, group_id);
    let role_id = Ulid::from_bytes([42; 16]);
    let node_id = node.state.get_node_id();
    let permissions = rules
        .iter()
        .map(|(key, permission)| {
            let path = object_permission_path(realm, group_id, node_id, BUCKET, key);
            (path, permission.clone())
        })
        .collect();
    group_auth.roles.insert(
        role_id,
        Role {
            role_id,
            name: "drop".into(),
            permissions,
            assigned_users: [user].into(),
        },
    );
    let group = Group {
        display_name: "routed".into(),
        group_id,
        realm_id: realm,
        roles: group_auth.roles.keys().copied().collect(),
        owner: node.owner.user_id,
    };
    let actor = Actor {
        node_id,
        user_id: node.owner.user_id,
        realm_id: realm,
    };
    let context = node.state.get_ctx();
    let rows = [
        (AUTH_KEYSPACE, group_auth.to_bytes(&actor).unwrap()),
        (GROUP_KEYSPACE, group.to_bytes(&actor).unwrap()),
    ];
    for (key_space, value) in rows {
        let key = group_id.to_bytes().to_vec().into();
        crate::tests::routes::write_doc(&context, key_space, key, value.into()).await;
    }
}

#[tokio::test]
async fn bucket_role_shares() {
    // A role on everything below the bucket may share it whole; one on a folder may not.
    let node = node_state().await;
    put_text(&node, "open/a.txt", "a").await;
    let user = node.stranger.clone();
    for (rule, shares) in [("open/**", false), ("**", true)] {
        grant(&node, user.user_id, &[(rule, Permission::READ)]).await;
        let link = create(&node, &user, bucket_request(ShareModeBody::Read)).await;
        assert_eq!(link.is_ok(), shares, "{rule}");
        if let Ok(link) = link {
            let visit = open(&node, &link.token, None).await.unwrap();
            assert_eq!(list(&node, &visit, "open/").await.unwrap(), ["open/a.txt"]);
        }
        // Reading never makes a link that uploads.
        let upload = bucket_request(ShareModeBody::ReadUpload);
        assert!(create(&node, &user, upload).await.is_err());
    }
}

#[tokio::test]
async fn upload_authorizes_name() {
    // The creator may write `report.txt` only; a renamed upload must not slip past that.
    let node = node_state().await;
    put_text(&node, "drop/report.txt", "original").await;
    let writer = node.stranger.clone();
    let rules = [
        ("drop/", Permission::WRITE),
        ("drop/report.txt", Permission::WRITE),
    ];
    grant(&node, writer.user_id, &rules).await;
    let link = create(
        &node,
        &writer,
        folder_request("drop/", ShareModeBody::Upload),
    )
    .await
    .unwrap();
    let visit = open(&node, &link.token, None).await.unwrap();
    let error = upload(&node, &visit, "report.txt", "new")
        .await
        .unwrap_err();
    assert_eq!(code(error), "share_unavailable");
    let info = bucket_info(&node.state, BUCKET).await.unwrap();
    let renamed = super::visit::current_version(&node.state, BUCKET, "drop/report (1).txt").await;
    assert!(matches!(renamed, Err(ServerError::NotFound)), "{info:?}");
}

#[tokio::test]
async fn unique_upload_names() {
    let node = node_state().await;
    let link = create(
        &node,
        &node.owner,
        folder_request("drop/", ShareModeBody::Upload),
    )
    .await
    .unwrap();
    let visit = open(&node, &link.token, None).await.unwrap();
    // A running upload holds its name, so the next one takes another.
    let claim = aruna_ops_data::shares::names::ClaimNameOperation::new(
        BUCKET,
        "drop/a.txt",
        unix_timestamp_secs(),
        unix_timestamp_secs() + 60,
    );
    assert!(drive(claim, &node.state.get_ctx()).await.unwrap());
    assert_eq!(
        upload(&node, &visit, "a.txt", "one").await.unwrap(),
        "a (1).txt"
    );
    let (first, second) = tokio::join!(
        upload(&node, &visit, "b.txt", "first"),
        upload(&node, &visit, "b.txt", "second"),
    );
    let mut names = [first.unwrap(), second.unwrap()];
    names.sort();
    assert_eq!(names, ["b (1).txt", "b.txt"]);
    let reader = create(
        &node,
        &node.owner,
        folder_request("drop/", ShareModeBody::Read),
    )
    .await
    .unwrap();
    let read_visit = open(&node, &reader.token, None).await.unwrap();
    let (_, one) = download(&node, &read_visit, "b.txt").await.unwrap();
    let (_, two) = download(&node, &read_visit, "b (1).txt").await.unwrap();
    let mut bodies = [one, two];
    bodies.sort();
    assert_eq!(bodies, [b"first".to_vec(), b"second".to_vec()]);
}

#[tokio::test]
async fn large_upload_bodies() {
    use tower::ServiceExt;
    let node = node_state().await;
    let link = create(
        &node,
        &node.owner,
        folder_request("drop/", ShareModeBody::Upload),
    )
    .await
    .unwrap();
    let visit = open(&node, &link.token, None).await.unwrap();
    let app = super::router()
        .split_for_parts()
        .0
        .with_state(node.state.clone());
    let large = "x".repeat(100 * 1024);
    let request = |method: &str, uri: &str, token: &str, body: String| {
        let mut request = axum::http::Request::builder()
            .method(method)
            .uri(uri)
            .header(header::AUTHORIZATION, format!("Share {token}"))
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(body))
            .unwrap();
        request.extensions_mut().insert(peer());
        request
    };
    let password = format!("{{\"password\":\"{large}\"}}");
    let open = request("POST", "/shares/open", &link.token, password);
    let answer = app.clone().oneshot(open).await.unwrap();
    assert_eq!(answer.status(), StatusCode::PAYLOAD_TOO_LARGE);
    let upload = request("PUT", "/shares/visit/uploads?name=big.txt", &visit, large);
    let answer = app.oneshot(upload).await.unwrap();
    assert_eq!(answer.status(), StatusCode::CREATED);
}

#[tokio::test]
async fn visit_ends_ticket() {
    let node = node_state().await;
    put_text(&node, "shared/a.txt", "alpha").await;
    let link = create(
        &node,
        &node.owner,
        folder_request("shared/", ShareModeBody::Read),
    )
    .await
    .unwrap();
    let id = Ulid::from_string(&link.share.id).unwrap();
    let stored = drive(GetShareOperation::new(id), &node.state.get_ctx())
        .await
        .unwrap()
        .unwrap();
    let visit_end = unix_timestamp_secs() + 5;
    let short_visit = stored.visit_token(visit_end);
    let Json(ticket) = create_ticket(
        State(node.state.clone()),
        share_headers(&short_visit),
        JsonBody(TicketRequest {
            name: "a.txt".into(),
        }),
    )
    .await
    .unwrap();
    assert_eq!(ticket.expires_at, rfc3339(visit_end));
}

#[tokio::test]
async fn owner_sees_counts() {
    let node = node_state().await;
    put_text(&node, "drop/a.txt", "alpha").await;
    let link = create(
        &node,
        &node.owner,
        folder_request("drop/", ShareModeBody::ReadUpload),
    )
    .await
    .unwrap();
    assert_eq!((link.share.downloads, link.share.uploads), (0, 0));
    assert!(link.share.last_access_at.is_none());
    let visit = open(&node, &link.token, None).await.unwrap();
    download(&node, &visit, "a.txt").await.unwrap();
    download(&node, &visit, "a.txt").await.unwrap();
    upload(&node, &visit, "b.txt", "beta").await.unwrap();
    let Json(listed) = list_shares(
        State(node.state.clone()),
        UnrestrictedAuth(node.owner.clone()),
        axum::extract::Query(Default::default()),
    )
    .await
    .unwrap();
    let share = &listed.shares[0];
    assert_eq!((share.downloads, share.uploads), (2, 1));
    assert!(share.last_access_at.is_some());
    let Json(details) = get_share(
        State(node.state.clone()),
        UnrestrictedAuth(node.owner.clone()),
        Path(link.share.id.clone()),
    )
    .await
    .unwrap();
    assert_eq!((details.share.downloads, details.share.uploads), (2, 1));
}

#[tokio::test]
async fn deactivation_ends_open() {
    use aruna_core::document::DocumentTarget;
    use aruna_core::effects::Effect;
    use aruna_core::structs::identity::auth::Actor;
    use aruna_core::structs::identity::user::User;
    let node = node_state().await;
    let mut request = folder_request("shared/", ShareModeBody::Read);
    request.password = Some("correct horse".into());
    let link = create(&node, &node.owner, request).await.unwrap();
    let creator = DocumentTarget::User {
        user_id: node.owner.user_id,
    };
    let account = User {
        user_id: node.owner.user_id,
        name: "owner".into(),
        subject_ids: Vec::new(),
        alias_user_ids: Default::default(),
        attributes: [(
            aruna_core::user::validation::DEACTIVATED_ATTRIBUTE.to_string(),
            "true".to_string(),
        )]
        .into(),
    };
    let actor = Actor {
        node_id: node.state.get_node_id(),
        user_id: node.owner.user_id,
        realm_id: node.owner.realm_id,
    };
    let bytes = account.to_bytes(&actor).unwrap();
    let write = aruna_ops_identity::document_repository::write_effect(&creator, bytes, None);
    let Effect::Storage(write) = write else {
        panic!("a user document is one storage write");
    };
    node.state
        .get_ctx()
        .storage_handle
        .send_storage_effect(write)
        .await;
    // No password step and no log entry: the link answers like an ended one.
    for password in [None, Some("wrong"), Some("correct horse")] {
        let error = open(&node, &link.token, password).await.unwrap_err();
        assert_eq!(code(error), "share_unavailable");
    }
    let Json(details) = get_share(
        State(node.state.clone()),
        UnrestrictedAuth(node.owner.clone()),
        Path(link.share.id.clone()),
    )
    .await
    .unwrap();
    assert!(details.share.last_access_at.is_none());
    let Json(log) = share_log(
        State(node.state.clone()),
        UnrestrictedAuth(node.owner.clone()),
        Path(link.share.id.clone()),
        Query(ShareLogQuery::default()),
    )
    .await
    .unwrap();
    assert!(log.entries.is_empty());
}

// Ending all access of a user also closes the links they made, for open visits too. A link made
// after that works.
#[tokio::test]
async fn cutoff_closes_links() {
    use aruna_core::auth::{user_cutoff_expiry, user_cutoff_hash};
    use aruna_core::keyspaces::REALM_CONFIG_KEYSPACE;
    use aruna_core::structs::identity::auth::Actor;
    use aruna_core::structs::identity::realm::TokenRevocation;
    use aruna_ops_data::shares::store::save_rows;
    use aruna_ops_identity::document_repository::GetConfigOperation;
    let node = node_state().await;
    let context = node.state.get_ctx();
    let realm_id = node.owner.realm_id;
    let request = || folder_request("shared/", ShareModeBody::ReadUpload);
    let old = create(&node, &node.owner, request()).await.unwrap();
    let visit = open(&node, &old.token, None).await.unwrap();
    // The link is dated back, so that the cutoff lies between it and the next one.
    let id = Ulid::from_string(&old.share.id).unwrap();
    let read = drive(GetShareOperation::new(id), &context).await;
    let mut link = read.unwrap().unwrap();
    link.created_at -= 100;
    for (key_space, key, value) in save_rows(&link).unwrap() {
        crate::tests::routes::write_doc(&context, key_space, key, value).await;
    }
    let read = drive(GetConfigOperation::new(realm_id), &context).await;
    let mut config = read.unwrap();
    config.revoked_tokens.push(TokenRevocation {
        token_hash: user_cutoff_hash(&node.owner.user_id),
        expires_at: user_cutoff_expiry(link.created_at + 50),
    });
    let actor = Actor {
        node_id: node.state.get_node_id(),
        user_id: node.owner.user_id,
        realm_id,
    };
    let key = realm_id.as_bytes().to_vec().into();
    let value = config.to_bytes(&actor).unwrap().into();
    crate::tests::routes::write_doc(&context, REALM_CONFIG_KEYSPACE, key, value).await;

    let opened = open(&node, &old.token, None).await.map(|_| ());
    let listed = list(&node, &visit, "").await.map(|_| ());
    let uploaded = upload(&node, &visit, "a.txt", "x").await.map(|_| ());
    let answers = [opened, listed, uploaded].map(|answer| answer.map_err(code));
    assert_eq!(answers, [Err("share_unavailable"); 3]);
    let owner = || UnrestrictedAuth(node.owner.clone());
    let path = Path(old.share.id.clone());
    let read = get_share(State(node.state.clone()), owner(), path).await;
    assert_eq!(read.unwrap().0.share.status, ShareStatus::Revoked);
    let page = Query(InventoryQuery::default());
    let links = list_shares(State(node.state.clone()), owner(), page).await;
    assert_eq!(links.unwrap().0.shares[0].status, ShareStatus::Revoked);

    // A deactivation moves the cutoff some minutes ahead; a link made in them still works.
    config.revoked_tokens.push(TokenRevocation {
        token_hash: user_cutoff_hash(&node.owner.user_id),
        expires_at: user_cutoff_expiry(aruna_clock::unix_timestamp_secs() + 300),
    });
    let value = config.to_bytes(&actor).unwrap().into();
    let key = realm_id.as_bytes().to_vec().into();
    crate::tests::routes::write_doc(&context, REALM_CONFIG_KEYSPACE, key, value).await;
    let new = create(&node, &node.owner, request()).await.unwrap();
    let visit = open(&node, &new.token, None).await.unwrap();
    assert!(upload(&node, &visit, "b.txt", "x").await.is_ok());
}

#[tokio::test]
async fn ticket_survives_busy() {
    use crate::rate_limit::LocalKey;

    let node = node_state().await;
    put_text(&node, "shared/data.txt", "hello").await;
    let created = create(
        &node,
        &node.owner,
        folder_request("shared/", ShareModeBody::Read),
    )
    .await
    .unwrap();
    let visit = open(&node, &created.token, None).await.unwrap();
    let Json(issued) = create_ticket(
        State(node.state.clone()),
        share_headers(&visit),
        JsonBody(TicketRequest {
            name: "data.txt".to_string(),
        }),
    )
    .await
    .unwrap();
    let ticket = issued.path.split_once("ticket=").unwrap().1.to_string();
    let permits: Vec<_> = std::iter::from_fn(|| {
        node.state
            .rate_limits()
            .try_acquire_local(LocalKey::Ip(peer().0.ip()))
    })
    .collect();
    assert!(!permits.is_empty());
    assert_eq!(
        code(fetch(&node, &ticket).await.unwrap_err()),
        "rate_limited"
    );
    drop(permits);
    assert_eq!(fetch(&node, &ticket).await.unwrap(), b"hello");
}

#[tokio::test]
async fn refused_opens_wait() {
    // The limiter knows when the next try can pass, and the visitor is told.
    let node = node_state().await;
    let request = folder_request("shared/", ShareModeBody::Read);
    let link = create(&node, &node.owner, request).await.unwrap();
    let mut refused = None;
    for _ in 0..100 {
        refused = open(&node, &link.token, None).await.err();
        if refused.is_some() {
            break;
        }
    }
    let response = refused.unwrap().into_response();
    assert_eq!(response.status(), StatusCode::TOO_MANY_REQUESTS);
    assert!(response.headers().contains_key(header::RETRY_AFTER));
}
