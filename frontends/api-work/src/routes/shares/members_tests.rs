//! Tests share links on a distributed bucket: the member a link was made on serves the visit,
//! and the keys of another member's range are listed, read and written at that member.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::visit::{
    DownloadQuery, OpenShareRequest, TicketRequest, UploadQuery, VisitListQuery, VisitListing,
    create_ticket, download_file, list_files, open_share, upload_file,
};
use super::*;
use crate::auth::UnrestrictedAuth;
use crate::tests::members::{BUCKET, Members, members};
use crate::tests::routes::test_state;
use aruna_core::structs::identity::auth::NodeCapabilities;
use axum::body::{Body, to_bytes};
use axum::extract::ConnectInfo;
use axum::http::{HeaderMap, HeaderValue, header};
use s3s::S3;
use s3s::dto::StreamingBlob;
use std::net::SocketAddr;

/// Two members split at `m`: member 0 serves the links and coordinates the keys below `m`,
/// member 1 the rest.
struct Shared {
    members: Members,
    state: Arc<ServerState>,
    owner: AuthContext,
}

async fn shared() -> Shared {
    shared_ranges(&["m"]).await
}

/// Two members whose bucket ranges start at `bounds`.
async fn shared_ranges(bounds: &[&str]) -> Shared {
    let members = members(2, bounds, 0).await;
    let node = &members.nodes[0];
    let capabilities = NodeCapabilities::user_node(members.realm_id).unwrap();
    let context = node.context.clone();
    let state = test_state(context, members.realm_id, node.node_id(), capabilities).await;
    let owner = AuthContext {
        user_id: members.user.user_identity,
        realm_id: members.realm_id,
        path_restrictions: None,
        session: None,
    };
    Shared {
        members,
        state: Arc::new(state),
        owner,
    }
}

/// An S3 request on member `on` as the access hook admits the owner's own credential.
async fn s3_request<T>(
    shared: &Shared,
    on: usize,
    input: T,
    method: http::Method,
) -> s3s::S3Request<T> {
    let node = &shared.members.nodes[on];
    let mut extensions = http::Extensions::new();
    extensions.insert(shared.members.user_on(on));
    extensions.insert(node.bucket().await);
    extensions.insert(aruna_core::request_policy::PolicyRequestExtras::rest());
    s3s::S3Request {
        input,
        method,
        uri: http::Uri::from_static("/"),
        headers: HeaderMap::new(),
        extensions,
        credentials: None,
        region: None,
        service: None,
        trailing_headers: None,
    }
}

/// Stores `text` as `key` through member `on`, which forwards keys it does not coordinate.
async fn put(shared: &Shared, on: usize, key: &str, text: &str) {
    let input = s3s::dto::PutObjectInput {
        bucket: BUCKET.to_string(),
        key: key.to_string(),
        content_length: Some(text.len() as i64),
        body: Some(StreamingBlob::from(bytes::Bytes::from(text.to_string()))),
        ..Default::default()
    };
    let request = s3_request(shared, on, input, http::Method::PUT).await;
    shared.members.nodes[on]
        .service
        .put_object(request)
        .await
        .unwrap();
}

/// The bytes of `key` as member `on` reads them, or `None` when it has no such key.
async fn stored(shared: &Shared, on: usize, key: &str) -> Option<Vec<u8>> {
    use futures_util::TryStreamExt;
    let input = s3s::dto::GetObjectInput {
        bucket: BUCKET.to_string(),
        key: key.to_string(),
        ..Default::default()
    };
    let request = s3_request(shared, on, input, http::Method::GET).await;
    let output = shared.members.nodes[on]
        .service
        .get_object(request)
        .await
        .ok()?
        .output;
    let chunks: Vec<bytes::Bytes> = output.body?.try_collect().await.unwrap();
    Some(chunks.concat())
}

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
        ServerError::NotFound => "not_found",
        ServerError::Conflict(_) => "conflict",
        other => panic!("unexpected error {other:?}"),
    }
}

/// A link to the whole bucket in `mode`, and an open visit of it.
async fn visit(shared: &Shared, mode: ShareModeBody) -> (ShareDetails, String) {
    let request = CreateShareRequest {
        target: ShareTargetBody::Bucket {
            bucket: BUCKET.to_string(),
        },
        mode,
        label: String::new(),
        expires_at: None,
        password: None,
    };
    let state = State(shared.state.clone());
    let auth = shared.owner.clone();
    let (_, Json(link)) = create_share(state, UnrestrictedAuth(auth), JsonBody(request))
        .await
        .unwrap();
    let headers = share_headers(&link.token);
    let opened = open_share(
        State(shared.state.clone()),
        peer(),
        headers,
        Some(Json(OpenShareRequest::default())),
    )
    .await;
    let Json(opened) = opened.unwrap();
    (link, opened.visit_token)
}

async fn page(
    shared: &Shared,
    visit: &str,
    (prefix, cursor, limit): (&str, Option<String>, Option<usize>),
) -> ServerResult<VisitListing> {
    let query = VisitListQuery {
        prefix: Some(prefix.to_string()),
        cursor,
        limit,
    };
    let state = State(shared.state.clone());
    let Json(page) = list_files(state, share_headers(visit), Query(query)).await?;
    Ok(page)
}

/// Every name of one folder, page by page, files and folders in key order.
async fn names(
    shared: &Shared,
    visit: &str,
    prefix: &str,
    limit: usize,
) -> ServerResult<Vec<String>> {
    let (mut names, mut cursor) = (Vec::new(), None);
    loop {
        let listed = page(shared, visit, (prefix, cursor, Some(limit))).await?;
        let mut entries: Vec<String> = (listed.files.into_iter().map(|file| file.name))
            .chain(listed.folders)
            .collect();
        entries.sort();
        names.extend(entries);
        cursor = listed.next_cursor;
        if cursor.is_none() {
            return Ok(names);
        }
    }
}

async fn ticket(shared: &Shared, visit: &str, name: &str) -> ServerResult<String> {
    let request = TicketRequest {
        name: name.to_string(),
    };
    let state = State(shared.state.clone());
    let Json(ticket) = create_ticket(state, share_headers(visit), JsonBody(request)).await?;
    Ok(ticket.path.split_once("ticket=").unwrap().1.to_string())
}

async fn fetch(shared: &Shared, ticket: &str) -> ServerResult<Vec<u8>> {
    let query = Query(DownloadQuery {
        ticket: ticket.to_string(),
    });
    let state = State(shared.state.clone());
    let response = download_file(state, peer(), HeaderMap::new(), query).await?;
    Ok(to_bytes(response.into_body(), usize::MAX)
        .await
        .unwrap()
        .to_vec())
}

async fn upload(shared: &Shared, visit: &str, name: &str, text: &str) -> ServerResult<String> {
    let query = Query(UploadQuery {
        name: name.to_string(),
    });
    let mut headers = share_headers(visit);
    headers.insert(header::CONTENT_LENGTH, HeaderValue::from(text.len()));
    let body = Body::from(text.to_string());
    let state = State(shared.state.clone());
    let uploaded = upload_file(state, peer(), headers, query, body).await;
    uploaded.map(|(_, Json(uploaded))| uploaded.name)
}

// The member a link was made on lists both ranges in key order, and its pages go on across
// the range bound without losing or repeating a name.
#[tokio::test]
async fn members_listed_together() {
    let shared = shared().await;
    put(&shared, 0, "a.txt", "alpha").await;
    put(&shared, 0, "d/b.txt", "beta").await;
    for key in ["x.txt", "x/deep.txt", "y.txt"] {
        put(&shared, 1, key, "far").await;
    }
    let (_, visit) = visit(&shared, ShareModeBody::Read).await;
    let all = ["a.txt", "d/", "x.txt", "x/", "y.txt"];
    let mut whole = names(&shared, &visit, "", 100).await.unwrap();
    whole.sort();
    assert_eq!(whole, all);
    let mut paged = names(&shared, &visit, "", 1).await.unwrap();
    paged.sort();
    assert_eq!(paged, all);
    assert_eq!(
        names(&shared, &visit, "x/", 10).await.unwrap(),
        ["x/deep.txt"]
    );
    let listed = page(&shared, &visit, ("", None, None)).await.unwrap();
    let far = listed
        .files
        .iter()
        .find(|file| file.name == "y.txt")
        .unwrap();
    assert_eq!(far.size, Some(3));
    assert!(far.last_modified.is_some());
}

// A share policy on the holder decides each key it lists: denied names and sizes stay out of
// the visit, folders included.
#[tokio::test]
async fn holder_policy_hides() {
    let shared = shared().await;
    put(&shared, 1, "public.txt", "open").await;
    put(&shared, 1, "private/secret.txt", "closed").await;
    let expression = "request.session.kind == 'share' && path.contains('/private/')";
    shared.members.deny_on(1, expression).await;
    let (_, visit) = visit(&shared, ShareModeBody::Read).await;
    assert_eq!(
        names(&shared, &visit, "", 100).await.unwrap(),
        ["public.txt"]
    );
    assert!(
        names(&shared, &visit, "private/", 100)
            .await
            .unwrap()
            .is_empty()
    );
    // The owner's own S3 listing on that member still shows the key.
    assert!(stored(&shared, 1, "private/secret.txt").await.is_some());
}

// The serving member decides the keys another member lists as it decides its own tickets: a
// share policy on this member hides them, and no cursor names a hidden entry.
#[tokio::test]
async fn serving_policy_hides() {
    use aruna_ops_data::s3::object::pages::decode_resume;
    let shared = shared().await;
    put(&shared, 1, "a.txt", "first").await;
    put(&shared, 1, "private/secret.txt", "closed").await;
    put(&shared, 1, "public.txt", "open").await;
    let expression = "request.session.kind == 'share' && path.contains('/private/')";
    shared.members.deny_on(0, expression).await;
    let (_, visit) = visit(&shared, ShareModeBody::Read).await;
    let error = ticket(&shared, &visit, "private/secret.txt")
        .await
        .unwrap_err();
    assert_eq!(code(error), "share_unavailable");
    assert_eq!(
        names(&shared, &visit, "", 100).await.unwrap(),
        ["a.txt", "public.txt"]
    );
    let listed = page(&shared, &visit, ("private/", None, None))
        .await
        .unwrap();
    assert!(listed.files.is_empty() && listed.folders.is_empty());
    // One entry a page puts a cursor next to the hidden folder; every cursor must decode.
    let (mut cursor, mut shown, mut cursors) = (None, Vec::new(), 0);
    loop {
        let listed = page(&shared, &visit, ("", cursor, Some(1))).await.unwrap();
        shown.extend(listed.files.into_iter().map(|file| file.name));
        shown.extend(listed.folders);
        let Some(next) = listed.next_cursor else {
            break;
        };
        let resume = decode_resume(&next).expect("a visit cursor decodes");
        let fields = visible_fields(&resume);
        assert!(
            fields.iter().all(|field| !field.contains("private")),
            "{resume:?}"
        );
        cursors += 1;
        cursor = Some(next);
    }
    assert!(cursors > 0, "the listing needs a cursor");
    assert_eq!(shown, ["a.txt", "public.txt"]);
}

/// Every field of a cursor a visitor can read; each cursor shape is named, so a new one must
/// be added here.
fn visible_fields(resume: &aruna_ops_data::s3::object::pages::Resume) -> Vec<String> {
    use aruna_ops_data::s3::object::pages::Resume;
    match resume {
        Resume::After { key, group } => [Some(key.clone()), group.clone()]
            .into_iter()
            .flatten()
            .collect(),
        Resume::From(lower) => vec![lower.clone()],
        Resume::Hidden {
            lower,
            cursor,
            group,
            ..
        } => [Some(lower.clone()), Some(cursor.clone()), group.clone()]
            .into_iter()
            .flatten()
            .collect(),
    }
}

// A page that visits its bound of empty ranges goes on from the next range's lower bound.
#[tokio::test]
async fn empty_ranges_resume() {
    use aruna_ops_data::s3::object::pages::{Resume, decode_resume};
    let bounds: Vec<String> = (0..64).map(|n| format!("k{n:02}")).collect();
    let bounds: Vec<&str> = bounds.iter().map(String::as_str).collect();
    let shared = shared_ranges(&bounds).await;
    put(&shared, 0, "z.txt", "last").await;
    let (_, visit) = visit(&shared, ShareModeBody::Read).await;
    let listed = page(&shared, &visit, ("", None, Some(10))).await.unwrap();
    assert!(listed.files.is_empty() && listed.folders.is_empty());
    let next = listed.next_cursor.expect("the range bound ends the page");
    assert_eq!(
        decode_resume(&next).unwrap(),
        Resume::From("k63".to_string())
    );
    let rest = page(&shared, &visit, ("", Some(next), Some(10)))
        .await
        .unwrap();
    let names: Vec<_> = rest.files.into_iter().map(|file| file.name).collect();
    assert_eq!(names, ["z.txt"]);
}

// The serving member's own policy hides a run longer than its scan budget: the page stops among
// the hidden entries with a sealed cursor that names none of them. A holder's sealed cursor is
// followed by the serving member's own scan, so only this member's rules end a page there.
#[tokio::test]
async fn hidden_run_resumes() {
    use aruna_ops_data::s3::object::pages::{Resume, decode_resume};
    use aruna_ops_data::s3::object::visible::SCAN_BUDGET;
    let shared = shared().await;
    // Member 0 coordinates the keys below "m"; the visible key sorts after the hidden run.
    for n in 0..=SCAN_BUDGET {
        put(&shared, 0, &format!("hidden{n:04}.txt"), "closed").await;
    }
    put(&shared, 0, "i.txt", "open").await;
    let expression = "request.session.kind == 'share' && path.contains('/hidden')";
    shared.members.deny_on(0, expression).await;
    let (_, visit) = visit(&shared, ShareModeBody::Read).await;
    let listed = page(&shared, &visit, ("", None, Some(10))).await.unwrap();
    assert!(listed.files.is_empty());
    let next = listed.next_cursor.expect("the scan budget ends the page");
    let resume = decode_resume(&next).unwrap();
    assert!(matches!(resume, Resume::Hidden { .. }), "{resume:?}");
    let fields = visible_fields(&resume);
    assert!(
        fields.iter().all(|field| !field.contains("hidden")),
        "{resume:?}"
    );
    let rest = page(&shared, &visit, ("", Some(next), Some(10)))
        .await
        .unwrap();
    let names: Vec<_> = rest.files.into_iter().map(|file| file.name).collect();
    assert_eq!(names, ["i.txt"]);
}

#[test]
fn cursor_fields_named() {
    // Each cursor shape shows the path parts it carries, so the check above sees them.
    use aruna_ops_data::s3::object::pages::Resume;
    let after = Resume::After {
        key: "private/a".into(),
        group: Some("private/".into()),
    };
    assert_eq!(visible_fields(&after), ["private/a", "private/"]);
    assert_eq!(
        visible_fields(&Resume::From("private/b".into())),
        ["private/b"]
    );
    let hidden = Resume::Hidden {
        lower: "private/c".into(),
        node: iroh::SecretKey::from_bytes(&[1; 32]).public(),
        copy: false,
        cursor: "sealed".into(),
        group: None,
    };
    assert_eq!(visible_fields(&hidden), ["private/c", "sealed"]);
}

// A range whose coordinator is down cannot be listed or written, and the visitor is told to
// retry; this member's own range still takes uploads.
#[tokio::test]
async fn coordinator_down_refused() {
    let mut shared = shared().await;
    put(&shared, 0, "a.txt", "alpha").await;
    let (_, visit) = visit(&shared, ShareModeBody::ReadUpload).await;
    shared.members.nodes[1].stop().await;
    let error = page(&shared, &visit, ("", None, None)).await.unwrap_err();
    assert_eq!(code(error), "range_unavailable");
    let error = upload(&shared, &visit, "x.txt", "far").await.unwrap_err();
    assert_eq!(code(error), "range_unavailable");
    assert_eq!(
        upload(&shared, &visit, "b.txt", "near").await.unwrap(),
        "b.txt"
    );
}

// An upload to another member's range lands at its coordinator and never replaces a live
// key there; a deleted key takes its name again.
#[tokio::test]
async fn uploads_reach_coordinator() {
    let shared = shared().await;
    put(&shared, 1, "y.txt", "kept").await;
    put(&shared, 1, "z.txt", "deleted").await;
    let input = s3s::dto::DeleteObjectInput {
        bucket: BUCKET.to_string(),
        key: "z.txt".to_string(),
        ..Default::default()
    };
    let request = s3_request(&shared, 1, input, http::Method::DELETE).await;
    shared.members.nodes[1]
        .service
        .delete_object(request)
        .await
        .unwrap();
    let (link, visit) = visit(&shared, ShareModeBody::Upload).await;
    assert_eq!(
        upload(&shared, &visit, "x.txt", "new").await.unwrap(),
        "x.txt"
    );
    assert_eq!(
        upload(&shared, &visit, "y.txt", "other").await.unwrap(),
        "y (1).txt"
    );
    assert_eq!(
        upload(&shared, &visit, "z.txt", "again").await.unwrap(),
        "z.txt"
    );
    assert_eq!(stored(&shared, 1, "x.txt").await.unwrap(), b"new");
    assert_eq!(stored(&shared, 1, "y.txt").await.unwrap(), b"kept");
    assert_eq!(stored(&shared, 1, "y (1).txt").await.unwrap(), b"other");
    assert_eq!(stored(&shared, 1, "z.txt").await.unwrap(), b"again");
    let state = State(shared.state.clone());
    let auth = shared.owner.clone();
    let query = Query(ShareLogQuery::default());
    let Json(log) = share_log(state, UnrestrictedAuth(auth), Path(link.share.id), query)
        .await
        .unwrap();
    let sizes: Vec<_> = log.entries.iter().filter_map(|entry| entry.bytes).collect();
    assert_eq!(sizes, [3, 5, 5]);
}

/// Gives the group a storage quota of `bytes` on member `on` only.
async fn quota_on(shared: &Shared, on: usize, bytes: u64) {
    use aruna_core::structs::identity::auth::Actor;
    use aruna_core::structs::identity::realm::{RealmConfigDocument, RealmNodeKind};
    let members = &shared.members;
    let mut config = RealmConfigDocument::default_for_realm(members.realm_id, Vec::new());
    for node in &members.nodes {
        config.ensure_node(node.node_id(), RealmNodeKind::Server);
    }
    config.quota.default_quota_bytes = Some(bytes);
    config.quota.grace_factor_percent = 100;
    let node = &members.nodes[on];
    let actor = Actor {
        node_id: node.node_id(),
        user_id: members.user.user_identity,
        realm_id: members.realm_id,
    };
    let value = config.to_bytes(&actor).unwrap();
    let key = (*members.realm_id.as_bytes()).into();
    let space = aruna_core::keyspaces::REALM_CONFIG_KEYSPACE;
    crate::tests::routes::write_doc(&node.context, space, key, value.into()).await;
}

// The coordinator charges an upload to its own quota: a quota there refuses a file for its
// range, and this member, without one, still takes its own keys.
#[tokio::test]
async fn quota_on_coordinator() {
    let shared = shared().await;
    quota_on(&shared, 1, 4).await;
    let (_, visit) = visit(&shared, ShareModeBody::Upload).await;
    let error = upload(&shared, &visit, "x.txt", "too large")
        .await
        .unwrap_err();
    assert_eq!(code(error), "conflict");
    assert!(stored(&shared, 1, "x.txt").await.is_none());
    assert_eq!(
        upload(&shared, &visit, "a.txt", "too large").await.unwrap(),
        "a.txt"
    );
}

// A key another member coordinates downloads through the link's member, and the owner's log
// records its size there.
#[tokio::test]
async fn remote_key_downloads() {
    let shared = shared().await;
    put(&shared, 1, "y.txt", "far away").await;
    let (link, visit) = visit(&shared, ShareModeBody::Read).await;
    let ticket = ticket(&shared, &visit, "y.txt").await.unwrap();
    assert_eq!(fetch(&shared, &ticket).await.unwrap(), b"far away");
    assert_eq!(
        code(fetch(&shared, &ticket).await.unwrap_err()),
        "share_unavailable"
    );
    assert_eq!(
        code(ticket_error(&shared, &visit, "gone.txt").await),
        "not_found"
    );
    let state = State(shared.state.clone());
    let auth = shared.owner.clone();
    let query = Query(ShareLogQuery::default());
    let Json(log) = share_log(state, UnrestrictedAuth(auth), Path(link.share.id), query)
        .await
        .unwrap();
    let download = log
        .entries
        .iter()
        .find(|entry| entry.action == "download")
        .unwrap();
    assert_eq!(download.bytes, Some(8));
}

async fn ticket_error(shared: &Shared, visit: &str, name: &str) -> ServerError {
    ticket(shared, visit, name).await.unwrap_err()
}

// Revoking or expiring the link on its member ends the next request for another member's key:
// a ticket already handed out and a listing alike.
#[tokio::test]
async fn ended_link_refused() {
    use aruna_core::effects::StorageEffect;
    use aruna_ops_data::shares::store::save_rows;
    let shared = shared().await;
    put(&shared, 1, "y.txt", "far").await;
    let (link, opened) = visit(&shared, ShareModeBody::Read).await;
    let issued = ticket(&shared, &opened, "y.txt").await.unwrap();
    let state = State(shared.state.clone());
    let auth = shared.owner.clone();
    revoke_share(state, UnrestrictedAuth(auth), Path(link.share.id))
        .await
        .unwrap();
    assert_eq!(
        code(fetch(&shared, &issued).await.unwrap_err()),
        "share_unavailable"
    );
    let listed = page(&shared, &opened, ("", None, None)).await.unwrap_err();
    assert_eq!(code(listed), "share_unavailable");

    let (link, opened) = visit(&shared, ShareModeBody::Read).await;
    let issued = ticket(&shared, &opened, "y.txt").await.unwrap();
    let id = Ulid::from_string(&link.share.id).unwrap();
    let context = shared.state.get_ctx();
    let mut stored = drive(GetShareOperation::new(id), &context)
        .await
        .unwrap()
        .unwrap();
    stored.expires_at = Some(unix_timestamp_secs() - 1);
    let writes = save_rows(&stored).unwrap();
    let write = StorageEffect::BatchWrite {
        writes,
        txn_id: None,
    };
    context.storage_handle.send_storage_effect(write).await;
    assert_eq!(
        code(fetch(&shared, &issued).await.unwrap_err()),
        "share_unavailable"
    );
    let listed = page(&shared, &opened, ("", None, None)).await.unwrap_err();
    assert_eq!(code(listed), "share_unavailable");
}

/// Dates the bucket on member `on` as created `secs` from now.
async fn created_later(shared: &Shared, on: usize, secs: u64) {
    use aruna_core::keyspaces::S3_BUCKET_KEYSPACE;
    let node = &shared.members.nodes[on];
    let capabilities = NodeCapabilities::user_node(shared.members.realm_id).unwrap();
    let (context, realm_id) = (node.context.clone(), shared.members.realm_id);
    let state = test_state(context, realm_id, node.node_id(), capabilities).await;
    let mut info = bucket_info(&state, BUCKET).await.unwrap();
    info.created_at = std::time::SystemTime::now() + std::time::Duration::from_secs(secs);
    let (key, row) = (BUCKET.as_bytes().to_vec(), info.to_bytes().unwrap());
    crate::tests::distributed::write(&state, S3_BUCKET_KEYSPACE, key, row).await;
}

// A member whose bucket is newer than the link, as one that joined later, still serves its keys.
// Once the bucket on the link's own node is another one, its visits end for all members' keys.
#[tokio::test]
async fn later_member_serves() {
    let shared = shared().await;
    put(&shared, 1, "y.txt", "far").await;
    let (_, opened) = visit(&shared, ShareModeBody::ReadUpload).await;
    created_later(&shared, 1, 5).await;
    let issued = ticket(&shared, &opened, "y.txt").await.unwrap();
    assert_eq!(fetch(&shared, &issued).await.unwrap(), b"far");
    let issued = ticket(&shared, &opened, "y.txt").await.unwrap();
    created_later(&shared, 0, 5).await;
    for refused in [
        fetch(&shared, &issued).await.map(drop),
        ticket(&shared, &opened, "y.txt").await.map(drop),
        page(&shared, &opened, ("", None, None)).await.map(drop),
        upload(&shared, &opened, "z.txt", "x").await.map(drop),
    ] {
        assert_eq!(code(refused.unwrap_err()), "share_unavailable");
    }
}

/// A peer S3 endpoint that lists `x/a.txt` for every listing and serves it for every read; a
/// request whose delegation names another group than `group` is denied, as a member does.
async fn listing_peer(group: Ulid) -> (String, tokio::task::JoinHandle<()>) {
    use aruna_core::structs::storage::distribution::delegation::{
        DELEGATION_HEADER, SignedDelegation,
    };
    let answer = move |uri: http::Uri, headers: HeaderMap| async move {
        let delegation = (headers.get(DELEGATION_HEADER))
            .and_then(|value| SignedDelegation::decode(value.to_str().ok()?).ok());
        if delegation.is_none_or(|signed| signed.delegation.group_id != group) {
            let denied = "<Error><Code>AccessDenied</Code><Message>group</Message></Error>";
            return (
                http::StatusCode::FORBIDDEN,
                [("x-amz-version-id", "")],
                denied,
            );
        }
        let listing = uri
            .query()
            .is_some_and(|query| query.contains("list-type=2"));
        let body = match listing {
            true => {
                "<ListBucketResult><Contents><Key>x/a.txt</Key><Size>6</Size>\
                     <LastModified>2026-10-30T08:00:00.000Z</LastModified></Contents>\
                     </ListBucketResult>"
            }
            false => "remote",
        };
        let version = [("x-amz-version-id", "01ARZ3NDEKTSV4RRFFQ69G5FAV")];
        (http::StatusCode::OK, version, body)
    };
    crate::tests::assistant::spawn_mock(axum::Router::new().fallback(answer)).await
}

/// Shares a dataset whose folder part lies in another member's range of a bucket in
/// `bucket_group`, then browses and downloads that part through the link's member.
async fn member_part(
    test: &crate::tests::metadata_state::TestState,
    bucket_group: Ulid,
) -> ServerResult<Vec<u8>> {
    use super::dataset::{
        DatasetTicketRequest, PartQuery, dataset_ticket, list_part, read_dataset,
    };
    use crate::tests::distributed::{PEER, distribute, node_id, publish_urls};
    let state = test.state.clone();
    distribute(&state, bucket_group, "spire").await;
    let (url, server) = listing_peer(bucket_group).await;
    publish_urls(&state, node_id(PEER), (&url, Some(&url))).await;
    let folder = format!(
        "arn:aruna:{}:{}:s3/spire/x/",
        state.get_realm_id(),
        state.get_node_id()
    );
    let document_id = crate::tests::datasets::describe(test, "/shared", false, &folder).await;
    let request = CreateShareRequest {
        target: ShareTargetBody::Dataset {
            dataset_id: document_id.to_string(),
        },
        mode: ShareModeBody::Read,
        label: String::new(),
        expires_at: None,
        password: None,
    };
    let auth = test.auth.clone();
    let (_, Json(link)) = create_share(
        State(state.clone()),
        UnrestrictedAuth(auth),
        JsonBody(request),
    )
    .await?;
    let open = Some(Json(OpenShareRequest::default()));
    let headers = share_headers(&link.token);
    let opened = open_share(State(state.clone()), peer(), headers, open).await;
    let visit = opened?.0.visit_token;
    let Json(dataset) = read_dataset(State(state.clone()), share_headers(&visit)).await?;
    assert_eq!(dataset.files.len(), 1, "{:?}", dataset.files);
    assert_eq!(dataset.files[0].kind, "folder");
    let part = dataset.files[0].entity_id.clone();
    let query = Query(PartQuery {
        part: part.clone(),
        prefix: None,
        cursor: None,
        limit: None,
    });
    let Json(listed) = list_part(State(state.clone()), share_headers(&visit), query).await?;
    let names: Vec<_> = listed.files.iter().map(|file| file.name.as_str()).collect();
    assert_eq!(names, ["a.txt"]);
    let request = JsonBody(DatasetTicketRequest {
        entity_id: part,
        name: Some("a.txt".to_string()),
    });
    let ticket = dataset_ticket(State(state.clone()), share_headers(&visit), request).await;
    let Json(ticket) = ticket?;
    let ticket = ticket.path.split_once("ticket=").unwrap().1.to_string();
    let query = Query(DownloadQuery { ticket });
    let response = download_file(State(state.clone()), peer(), HeaderMap::new(), query).await;
    let bytes = to_bytes(response?.into_body(), usize::MAX).await.unwrap();
    server.abort();
    Ok(bytes.to_vec())
}

// A dataset whose folder part lies in another member's range is browsed and downloaded
// through the link's member.
#[tokio::test]
async fn dataset_member_folder() {
    let test = crate::tests::metadata_state::setup_network_state().await;
    let group = test.group_id;
    assert_eq!(member_part(&test, group).await.unwrap(), b"remote");
}

// A part in a bucket of another group than the dataset's is read as that bucket's group, which
// the member checks the delegation against.
#[tokio::test]
async fn dataset_part_group() {
    use aruna_core::structs::identity::auth::Actor;
    let test = crate::tests::metadata_state::setup_network_state().await;
    let other = Ulid::from_bytes([31; 16]);
    let actor = Actor {
        node_id: test.state.get_node_id(),
        user_id: test.auth.user_id,
        realm_id: test.auth.realm_id,
    };
    let context = test.state.get_ctx();
    let (realm, owner) = (test.auth.realm_id, test.auth.user_id);
    crate::tests::routes::seed_group_docs(&context, realm, &actor, other, "other", owner).await;
    assert_eq!(member_part(&test, other).await.unwrap(), b"remote");
}

/// Indexes a new version of `x/a.txt` with content `hash` in `set_id` on this member, as
/// replication of the other member's range leaves it, and returns its id.
async fn index_content(state: &ServerState, set_id: Ulid, hash: [u8; 32]) -> Ulid {
    use crate::tests::distributed::write;
    use aruna_core::keyspaces::{CONTENT_INDEX_KEYSPACE, VERSION_INDEX_KEYSPACE};
    use aruna_core::structs::storage::distribution::OriginalEpoch;
    use aruna_core::structs::storage::distribution::hint::{SetHint, mint_version};
    use aruna_core::structs::storage::distribution::inventory::{
        IndexEntry, VersionEntry, content_key, index_key, version_position,
    };
    let version = mint_version(Ulid::generate(), Some(SetHint::of_set(set_id)));
    let position = version_position(set_id, "x/a.txt", OriginalEpoch(1), 1, version);
    let entry = IndexEntry {
        position,
        version: VersionEntry::default(),
    };
    let index = index_key(set_id, version);
    write(
        state,
        VERSION_INDEX_KEYSPACE,
        index,
        entry.to_bytes().unwrap(),
    )
    .await;
    let content = content_key(set_id, &hash, version);
    write(state, CONTENT_INDEX_KEYSPACE, content, Vec::new()).await;
    version
}

// A part named only by its global version or content hash is served when this node is a bound
// member of the set it resolves to, though no other part names that set or bucket.
#[tokio::test]
async fn dataset_global_parts() {
    use super::dataset::{DatasetTicketRequest, dataset_ticket, read_dataset};
    use crate::tests::distributed::{PEER, distribute, node_id, publish_urls};
    use aruna_core::structs::storage::data::identity::content_id;
    use aruna_core::structs::storage::global_id::GlobalId;
    let test = crate::tests::metadata_state::setup_network_state().await;
    let state = test.state.clone();
    let set_id = distribute(&state, test.group_id, "spire").await.set_id();
    let hash = [9; 32];
    let version = index_content(&state, set_id, hash).await;
    let (url, server) = listing_peer(test.group_id).await;
    publish_urls(&state, node_id(PEER), (&url, Some(&url))).await;
    let global = GlobalId::Version {
        realm_id: state.get_realm_id(),
        version_id: version,
    }
    .to_url();
    let parts = [(global.as_str(), "File"), (&content_id(hash), "File")];
    let describe = crate::tests::datasets::describe_parts(&test, "/shared", false, &parts);
    let document_id = describe.await;
    let request = CreateShareRequest {
        target: ShareTargetBody::Dataset {
            dataset_id: document_id.to_string(),
        },
        mode: ShareModeBody::Read,
        label: String::new(),
        expires_at: None,
        password: None,
    };
    let auth = test.auth.clone();
    let (_, Json(link)) = create_share(
        State(state.clone()),
        UnrestrictedAuth(auth),
        JsonBody(request),
    )
    .await
    .unwrap();
    let open = Some(Json(OpenShareRequest::default()));
    let opened = open_share(
        State(state.clone()),
        peer(),
        share_headers(&link.token),
        open,
    )
    .await;
    let visit = opened.unwrap().0.visit_token;
    let Json(dataset) = read_dataset(State(state.clone()), share_headers(&visit))
        .await
        .unwrap();
    let mut ids: Vec<_> = (dataset.files.iter())
        .map(|file| file.entity_id.clone())
        .collect();
    ids.sort();
    let mut expected = [global.clone(), content_id(hash)];
    expected.sort();
    assert_eq!(ids, expected);
    let request = JsonBody(DatasetTicketRequest {
        entity_id: global.clone(),
        name: None,
    });
    let ticket = dataset_ticket(State(state.clone()), share_headers(&visit), request).await;
    let ticket = ticket
        .unwrap()
        .0
        .path
        .split_once("ticket=")
        .unwrap()
        .1
        .to_string();
    let query = Query(DownloadQuery { ticket });
    let response = download_file(State(state.clone()), peer(), HeaderMap::new(), query).await;
    let bytes = to_bytes(response.unwrap().into_body(), usize::MAX)
        .await
        .unwrap();
    assert_eq!(bytes.as_ref(), b"remote");
    server.abort();
}

// A folder whose name holds glob characters is listed at the member that holds it, which
// admits the link's escaped folder scope as that literal folder.
#[tokio::test]
async fn escaped_folder_listed() {
    let shared = shared().await;
    put(&shared, 1, "results [1]/a.txt", "far").await;
    put(&shared, 1, "results [2]/b.txt", "other").await;
    let request = CreateShareRequest {
        target: ShareTargetBody::Folder {
            bucket: BUCKET.to_string(),
            prefix: "results [1]/".to_string(),
        },
        mode: ShareModeBody::Read,
        label: String::new(),
        expires_at: None,
        password: None,
    };
    let state = State(shared.state.clone());
    let auth = shared.owner.clone();
    let (_, Json(link)) = create_share(state, UnrestrictedAuth(auth), JsonBody(request))
        .await
        .unwrap();
    let open = Some(Json(OpenShareRequest::default()));
    let opened = open_share(
        State(shared.state.clone()),
        peer(),
        share_headers(&link.token),
        open,
    );
    let visit = opened.await.unwrap().0.visit_token;
    assert_eq!(names(&shared, &visit, "", 100).await.unwrap(), ["a.txt"]);
}

// Identical content in several sets is served from the first one the link's creator may read;
// a set the creator cannot read is passed over, though it resolves first.
#[tokio::test]
async fn content_skips_unreadable() {
    use super::dataset::{DatasetTicketRequest, dataset_ticket, read_dataset};
    use crate::tests::distributed::{LOCAL, PEER, distribute, node_id, publish_urls};
    use aruna_core::structs::identity::auth::Actor;
    use aruna_core::structs::storage::data::identity::content_id;
    use aruna_core::structs::storage::distribution::statement::SetRoot;
    let test = crate::tests::metadata_state::setup_network_state().await;
    let state = test.state.clone();
    let set_of = |owner_group| {
        let publisher = node_id(LOCAL);
        let nonce = [7; 16];
        SetRoot {
            publisher,
            owner_group,
            nonce,
        }
        .set_id()
    };
    // Sets resolve in id order: of two fixed groups, the one whose set sorts first is unreadable.
    let mut groups = [Ulid::from_bytes([41; 16]), Ulid::from_bytes([42; 16])];
    groups.sort_by_key(|group| set_of(*group));
    let [unreadable, readable] = groups;
    assert!(set_of(unreadable) < set_of(readable));
    let (context, realm) = (state.get_ctx(), test.auth.realm_id);
    let stranger = aruna_core::user::id::UserId::local(Ulid::from_bytes([98; 16]), realm);
    // The link's creator owns the readable group only; a stranger owns the other one.
    for (group, name, owner) in [
        (unreadable, "closed", stranger),
        (readable, "spire", test.auth.user_id),
    ] {
        let actor = Actor {
            node_id: state.get_node_id(),
            user_id: owner,
            realm_id: realm,
        };
        crate::tests::routes::seed_group_docs(&context, realm, &actor, group, name, owner).await;
    }
    let hash = [9; 32];
    for (group, bucket) in [(unreadable, "closed"), (readable, "spire")] {
        let set_id = distribute(&state, group, bucket).await.set_id();
        index_content(&state, set_id, hash).await;
    }
    let (url, server) = listing_peer(readable).await;
    publish_urls(&state, node_id(PEER), (&url, Some(&url))).await;
    let content = content_id(hash);
    let parts = [(content.as_str(), "File")];
    let describe = crate::tests::datasets::describe_parts(&test, "/shared", false, &parts);
    let document_id = describe.await;
    let request = CreateShareRequest {
        target: ShareTargetBody::Dataset {
            dataset_id: document_id.to_string(),
        },
        mode: ShareModeBody::Read,
        label: String::new(),
        expires_at: None,
        password: None,
    };
    let auth = test.auth.clone();
    let (_, Json(link)) = create_share(
        State(state.clone()),
        UnrestrictedAuth(auth),
        JsonBody(request),
    )
    .await
    .unwrap();
    let open = Some(Json(OpenShareRequest::default()));
    let opened = open_share(
        State(state.clone()),
        peer(),
        share_headers(&link.token),
        open,
    )
    .await;
    let visit = opened.unwrap().0.visit_token;
    let Json(dataset) = read_dataset(State(state.clone()), share_headers(&visit))
        .await
        .unwrap();
    let ids: Vec<_> = (dataset.files.iter())
        .map(|file| file.entity_id.clone())
        .collect();
    assert_eq!(ids, std::slice::from_ref(&content));
    let request = JsonBody(DatasetTicketRequest {
        entity_id: content,
        name: None,
    });
    let ticket = dataset_ticket(State(state.clone()), share_headers(&visit), request).await;
    let ticket = ticket
        .unwrap()
        .0
        .path
        .split_once("ticket=")
        .unwrap()
        .1
        .to_string();
    let query = Query(DownloadQuery { ticket });
    let response = download_file(State(state.clone()), peer(), HeaderMap::new(), query).await;
    let bytes = to_bytes(response.unwrap().into_body(), usize::MAX)
        .await
        .unwrap();
    assert_eq!(bytes.as_ref(), b"remote");
    server.abort();
}

/// A read link to the dataset `document_id` as the test's user, and an open visit of it.
async fn dataset_visit(
    test: &crate::tests::metadata_state::TestState,
    document_id: Ulid,
) -> HeaderMap {
    let request = CreateShareRequest {
        target: ShareTargetBody::Dataset {
            dataset_id: document_id.to_string(),
        },
        mode: ShareModeBody::Read,
        label: String::new(),
        expires_at: None,
        password: None,
    };
    let state = State(test.state.clone());
    let auth = UnrestrictedAuth(test.auth.clone());
    let (_, Json(link)) = create_share(state, auth, JsonBody(request)).await.unwrap();
    let open = Some(Json(OpenShareRequest::default()));
    let headers = share_headers(&link.token);
    let opened = open_share(State(test.state.clone()), peer(), headers, open).await;
    share_headers(&opened.unwrap().0.visit_token)
}

/// The entity ids the visit lists, sorted.
async fn listed_parts(
    test: &crate::tests::metadata_state::TestState,
    visit: &HeaderMap,
) -> Vec<String> {
    let state = State(test.state.clone());
    let Json(dataset) = super::dataset::read_dataset(state, visit.clone())
        .await
        .unwrap();
    let ids = dataset.files.into_iter().map(|file| file.entity_id);
    let mut ids: Vec<_> = ids.collect();
    ids.sort();
    ids
}

/// An ordinary bucket of a group `owner` alone belongs to.
async fn group_bucket(
    test: &crate::tests::metadata_state::TestState,
    (group_id, owner): (Ulid, aruna_core::user::id::UserId),
    bucket: &str,
) {
    use crate::tests::distributed::{bucket_info, write};
    use aruna_core::structs::identity::auth::Actor;
    let (context, realm) = (test.state.get_ctx(), test.auth.realm_id);
    let actor = Actor {
        node_id: test.state.get_node_id(),
        user_id: owner,
        realm_id: realm,
    };
    crate::tests::routes::seed_group_docs(&context, realm, &actor, group_id, bucket, owner).await;
    let info = bucket_info(group_id, None).to_bytes().unwrap();
    let space = aruna_core::keyspaces::S3_BUCKET_KEYSPACE;
    write(&test.state, space, bucket.as_bytes().to_vec(), info).await;
}

// Of identical files in ordinary buckets the first one the link's creator may read is served,
// though an unreadable one sorts before it.
#[tokio::test]
async fn copies_skip_unreadable() {
    use super::dataset::{DatasetTicketRequest, dataset_ticket};
    use aruna_core::keyspaces::PATHS_INDEX_KEYSPACE;
    use aruna_core::structs::storage::blob::HashIndex;
    use aruna_core::structs::storage::data::identity::content_id;
    let test = crate::tests::metadata_state::setup_state().await;
    let (realm, node) = (test.auth.realm_id, test.state.get_node_id());
    let stranger = aruna_core::user::id::UserId::local(Ulid::from_bytes([98; 16]), realm);
    let hash = [9; 32];
    for (seed, owner, bucket) in [(41, stranger, "closed"), (42, test.auth.user_id, "open")] {
        let group = Ulid::from_bytes([seed; 16]);
        group_bucket(&test, (group, owner), bucket).await;
        let version = Ulid::from_bytes([7; 16]);
        let copy = HashIndex::new(hash, version, realm, group, node, bucket, "a.txt");
        let key = copy.to_bytes().unwrap();
        crate::tests::distributed::write(&test.state, PATHS_INDEX_KEYSPACE, key, Vec::new()).await;
    }
    let content = content_id(hash);
    let parts = [(content.as_str(), "File")];
    let describe = crate::tests::datasets::describe_parts(&test, "/shared", false, &parts);
    let visit = dataset_visit(&test, describe.await).await;
    assert_eq!(
        listed_parts(&test, &visit).await,
        std::slice::from_ref(&content)
    );
    let request = JsonBody(DatasetTicketRequest {
        entity_id: content,
        name: None,
    });
    let ticket = dataset_ticket(State(test.state.clone()), visit, request).await;
    assert!(ticket.is_ok(), "{ticket:?}");
}

// A part added after the link was made opens no bucket the dataset did not name then, and no other
// place in a bucket of another group, though the link's creator may read it. Nor does it open the
// key where a file was found by its content or version.
#[tokio::test]
async fn later_parts_closed() {
    use super::dataset::{DatasetTicketRequest, dataset_ticket};
    use crate::routes::metadata::rocrate::add_data_entity;
    use aruna_core::keyspaces::PATHS_INDEX_KEYSPACE;
    use aruna_core::structs::storage::blob::HashIndex;
    use aruna_core::structs::storage::data::identity::content_id;
    use aruna_core::structs::storage::replication::VersionedObjectArn;
    let test = crate::tests::metadata_state::setup_state().await;
    let (creator, other) = (test.auth.user_id, Ulid::from_bytes([31; 16]));
    group_bucket(&test, (other, creator), "partner").await;
    group_bucket(&test, (other, creator), "private").await;
    crate::tests::datasets::store_bucket(&test, "own").await;
    crate::tests::datasets::store_bucket(&test, "unnamed").await;
    let (realm, node) = (test.auth.realm_id, test.state.get_node_id());
    let version = Ulid::from_bytes([7; 16]);
    let file = |bucket, key| {
        VersionedObjectArn::new(realm, node, bucket, key, version)
            .unwrap()
            .to_w3id()
    };
    let named_own = file("own", "first.txt");
    let folder = format!("arn:aruna:{realm}:{node}:s3/partner/in/");
    let (hash, first) = ([9; 32], Ulid::from_bytes([6; 16]));
    let copy = HashIndex::new(hash, first, realm, other, node, "partner", "c.txt");
    let key = copy.to_bytes().unwrap();
    crate::tests::distributed::write(&test.state, PATHS_INDEX_KEYSPACE, key, Vec::new()).await;
    let content = content_id(hash);
    // The file was renamed since: its version is at a key now that the dataset does not name.
    let old = VersionedObjectArn::new(realm, node, "partner", "old.txt", first).unwrap();
    let parts = vec![
        serde_json::json!({"@id": folder, "@type": "Dataset"}),
        serde_json::json!({"@id": content, "@type": "File", "contentUrl": old.to_w3id()}),
        serde_json::json!({"@id": named_own, "@type": "File"}),
    ];
    let owner = (&test.state, &test.auth, test.group_id);
    let describe = crate::tests::datasets::describe_entities(owner, "/shared", false, parts);
    let document_id = describe.await;
    let visit = dataset_visit(&test, document_id).await;
    let mut named = [folder.clone(), content.clone(), named_own.clone()];
    named.sort();
    assert_eq!(listed_parts(&test, &visit).await, named);
    let own = file("own", "a.txt");
    let inside = file("partner", "in/b.txt");
    let beside = file("partner", "c.txt");
    let private = file("private", "d.txt");
    let unnamed = file("unnamed", "e.txt");
    for id in [&own, &inside, &beside, &private, &unnamed] {
        let entity = serde_json::json!({"@id": id, "@type": "File", "name": "later"});
        let added = add_data_entity(
            State(test.state.clone()),
            crate::auth::RealmAuth(test.auth.clone()),
            axum::Extension(None),
            Path(document_id.to_string()),
            JsonBody(entity),
        );
        let _ = added.await.unwrap();
        crate::tests::metadata_fixtures::drain_metadata_background(&test.state).await;
    }
    let mut expected = [folder, content, named_own, own, inside];
    expected.sort();
    assert_eq!(listed_parts(&test, &visit).await, expected);
    for id in [beside, private, unnamed] {
        let request = JsonBody(DatasetTicketRequest {
            entity_id: id,
            name: None,
        });
        let ticket = dataset_ticket(State(test.state.clone()), visit.clone(), request).await;
        assert_eq!(code(ticket.unwrap_err()), "share_unavailable");
    }
}

// Saving a dataset turns the path beside a content hash into the version that is there by then.
// The file keeps the content its id names: that version only when it holds it.
#[tokio::test]
async fn named_hash_decides() {
    use super::dataset::{DatasetTicketRequest, dataset_ticket};
    use crate::tests::distributed::distribute;
    use aruna_core::keyspaces::PATHS_INDEX_KEYSPACE;
    use aruna_core::structs::storage::blob::HashIndex;
    use aruna_core::structs::storage::data::identity::content_id;
    use aruna_core::structs::storage::global_id::GlobalId;
    use aruna_core::structs::storage::share::TicketBody;
    use base64::Engine;
    let test = crate::tests::metadata_state::setup_network_state().await;
    let set_id = distribute(&test.state, test.group_id, "spire")
        .await
        .set_id();
    let (replaced, current) = ([9; 32], [8; 32]);
    let first = index_content(&test.state, set_id, replaced).await;
    let twin = index_content(&test.state, set_id, current).await;
    let later = index_content(&test.state, set_id, current).await;
    // A copy of the same bytes in another bucket does not go before the version that is named.
    crate::tests::datasets::store_bucket(&test, "own").await;
    let (realm, node) = (test.auth.realm_id, test.state.get_node_id());
    let copied = Ulid::from_bytes([6; 16]);
    let copy = HashIndex::new(current, copied, realm, test.group_id, node, "own", "c.txt");
    let key = copy.to_bytes().unwrap();
    crate::tests::distributed::write(&test.state, PATHS_INDEX_KEYSPACE, key, Vec::new()).await;
    let global = GlobalId::Version {
        realm_id: test.auth.realm_id,
        version_id: later,
    }
    .to_url();
    let file =
        |hash| serde_json::json!({"@id": content_id(hash), "@type": "File", "contentUrl": global});
    let owner = (&test.state, &test.auth, test.group_id);
    let files = vec![file(replaced), file(current)];
    let describe = crate::tests::datasets::describe_entities(owner, "/shared", false, files);
    let document_id = describe.await;
    let visit = dataset_visit(&test, document_id).await;
    for (hash, version) in [(replaced, first), (current, later)] {
        let request = JsonBody(DatasetTicketRequest {
            entity_id: content_id(hash),
            name: None,
        });
        let ticket = dataset_ticket(State(test.state.clone()), visit.clone(), request).await;
        let path = ticket.unwrap().0.path;
        let (body, _) = path
            .split_once("ticket=")
            .unwrap()
            .1
            .split_once('.')
            .unwrap();
        let body = base64::engine::general_purpose::URL_SAFE_NO_PAD.decode(body);
        let body: TicketBody = postcard::from_bytes(&body.unwrap()).unwrap();
        assert_eq!(body.version_id, Some(version), "{twin} holds the same");
    }
    // The bucket held a part when the link was made, so a later file there is open, too.
    let added = GlobalId::Version {
        realm_id: test.auth.realm_id,
        version_id: index_content(&test.state, set_id, [7; 32]).await,
    }
    .to_url();
    let entity = serde_json::json!({"@id": added, "@type": "File", "name": "later"});
    let saved = crate::routes::metadata::rocrate::add_data_entity(
        State(test.state.clone()),
        crate::auth::RealmAuth(test.auth.clone()),
        axum::Extension(None),
        Path(document_id.to_string()),
        JsonBody(entity),
    );
    let _ = saved.await.unwrap();
    crate::tests::metadata_fixtures::drain_metadata_background(&test.state).await;
    assert!(listed_parts(&test, &visit).await.contains(&added));
}
