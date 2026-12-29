//! Tests forwarding between in-process members of one distributed bucket: writes to the
//! range's coordinator, reads from a holder, copies, uploads and merged listings.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use aruna_core::request_policy::PolicyRequestExtras;
use aruna_core::structs::storage::blob::{BucketInfo, UserAccess};
use aruna_core::structs::storage::distribution::DataStrategy;
use aruna_core::structs::storage::distribution::delegation::Payload;
use http::{Extensions, HeaderMap, Method, Uri};
use s3s::dto::{ETag, ETagCondition, GetObjectInput, PutObjectInput, StreamingBlob};
use s3s::{S3, S3Request};

use aruna_ops_data::s3::object::delete::bulk::BulkDeleteEntry;

use super::reads::STALE_HEADER;
use crate::s3::auth::DelegatedRequest;
use crate::s3::server::body::DeleteObjectsBody;
use crate::tests::members::{BUCKET, Members, members};

/// The distribution record a member holds for `binding`.
async fn snapshot_of(
    service: &crate::s3::service::ArunaS3Service,
    binding: &aruna_core::structs::storage::distribution::DistributionBinding,
) -> aruna_core::structs::storage::distribution::snapshot::DistributionSnapshot {
    let view = aruna_ops_data::distribution::routing::bound_view(binding);
    let view = aruna_runner::driver::drive(view, service.state.as_ref());
    view.await.unwrap().head.snapshot
}

/// A request the access hook admitted for `user` on `bucket`.
fn request<T>(input: T, method: Method, user: UserAccess, bucket: BucketInfo) -> S3Request<T> {
    let mut extensions = Extensions::new();
    extensions.insert(user);
    extensions.insert(bucket);
    extensions.insert(PolicyRequestExtras::rest());
    S3Request {
        input,
        method,
        uri: Uri::from_static("/"),
        headers: HeaderMap::new(),
        extensions,
        credentials: None,
        region: None,
        service: None,
        trailing_headers: None,
    }
}

async fn body_of(blob: Option<StreamingBlob>) -> Vec<u8> {
    use futures_util::TryStreamExt;
    let chunks: Vec<bytes::Bytes> = blob.unwrap().try_collect().await.unwrap();
    chunks.concat()
}

/// Puts `body` as `key` through node `on`.
async fn put(members: &Members, on: usize, key: &str, body: &[u8]) -> String {
    let node = &members.nodes[on];
    let input = PutObjectInput {
        bucket: BUCKET.to_string(),
        key: key.to_string(),
        content_length: Some(body.len() as i64),
        body: Some(StreamingBlob::from(bytes::Bytes::copy_from_slice(body))),
        ..Default::default()
    };
    let put = request(input, Method::PUT, members.user_on(on), node.bucket().await);
    let output = node.service.put_object(put).await.unwrap().output;
    output
        .version_id
        .expect("the coordinator names the version")
}

// A write to a key another member coordinates lands there, and a read from a member keeping
// no records of the range is answered by that holder.
#[tokio::test]
async fn forwards_put_get() {
    let members = members(3, &["h", "p"], 0).await;
    let version = put(&members, 0, "k/one", b"forwarded").await;

    let coordinator = &members.nodes[1];
    let local = GetObjectInput {
        bucket: BUCKET.to_string(),
        key: "k/one".to_string(),
        ..Default::default()
    };
    let get = request(
        local.clone(),
        Method::GET,
        members.user_on(1),
        coordinator.bucket().await,
    );
    let output = coordinator.service.get_object(get).await.unwrap().output;
    assert_eq!(output.version_id.as_deref(), Some(version.as_str()));
    assert_eq!(body_of(output.body).await, b"forwarded");

    let entry = &members.nodes[0];
    let get = request(local, Method::GET, members.user_on(0), entry.bucket().await);
    let output = entry.service.get_object(get).await.unwrap().output;
    assert_eq!(output.version_id.as_deref(), Some(version.as_str()));
    assert_eq!(body_of(output.body).await, b"forwarded");
}

fn get_input(key: &str) -> GetObjectInput {
    GetObjectInput {
        bucket: BUCKET.to_string(),
        key: key.to_string(),
        ..Default::default()
    }
}

/// The error a GET of `key` through node `on` answers with.
async fn get_error(members: &Members, on: usize, key: &str) -> s3s::S3Error {
    let node = &members.nodes[on];
    let get = request(
        get_input(key),
        Method::GET,
        members.user_on(on),
        node.bucket().await,
    );
    match node.service.get_object(get).await {
        Ok(_) => panic!("{key} is still readable"),
        Err(error) => error,
    }
}

// A HEAD through a member keeping no records of the range is the holder's answer.
#[tokio::test]
async fn head_through_holder() {
    let members = members(3, &["h", "p"], 0).await;
    let version = put(&members, 1, "q/far", b"held").await;
    let node = &members.nodes[0];
    let input = s3s::dto::HeadObjectInput {
        bucket: BUCKET.to_string(),
        key: "q/far".to_string(),
        ..Default::default()
    };
    let head = request(input, Method::HEAD, members.user_on(0), node.bucket().await);
    let output = node.service.head_object(head).await.unwrap().output;
    assert_eq!(output.content_length, Some(4));
    assert_eq!(output.version_id.as_deref(), Some(version.as_str()));
}

// The attributes of a key this member keeps no records of are not answered as missing.
#[tokio::test]
async fn attributes_name_holder() {
    let members = members(3, &["h", "p"], 0).await;
    put(&members, 1, "k/held", b"held").await;
    for (on, held) in [(1, true), (0, false)] {
        let node = &members.nodes[on];
        let input = s3s::dto::GetObjectAttributesInput {
            bucket: BUCKET.to_string(),
            key: "k/held".to_string(),
            object_attributes: vec![s3s::dto::ObjectAttributes::from_static(
                s3s::dto::ObjectAttributes::OBJECT_SIZE,
            )],
            ..Default::default()
        };
        let asked = request(input, Method::GET, members.user_on(on), node.bucket().await);
        match node.service.get_object_attributes(asked).await {
            Ok(answer) => assert_eq!((held, answer.output.object_size), (true, Some(4))),
            Err(error) => assert_eq!((held, error.code().as_str()), (false, "RangeNotHeld")),
        }
    }
}

// The AWS command line asks for the tags of a file before it copies it in parts: a version a
// HEAD describes has none, here and through the member that holds it.
#[tokio::test]
async fn empty_tag_set() {
    let members = members(3, &["h", "p"], 0).await;
    let version = put(&members, 1, "q/far", b"held").await;
    for on in [2, 0] {
        let node = &members.nodes[on];
        let tags = async |key: &str| {
            let input = s3s::dto::GetObjectTaggingInput {
                bucket: BUCKET.to_string(),
                key: key.to_string(),
                ..Default::default()
            };
            let get = request(input, Method::GET, members.user_on(on), node.bucket().await);
            let answer = node.service.get_object_tagging(at(get, key, "tagging"));
            answer.await.map(|response| response.output)
        };
        let output = tags("q/far").await.unwrap();
        assert!(output.tag_set.is_empty());
        assert_eq!(output.version_id.as_deref(), Some(version.as_str()));
        let missing = tags("q/none").await.unwrap_err();
        assert_eq!(missing.status_code(), Some(http::StatusCode::NOT_FOUND));
    }
}

// A delete of a key another member coordinates sets its marker there, and a bulk delete
// keeps local keys and exact versions here while each foreign key goes to its coordinator.
#[tokio::test]
async fn deletes_reach_coordinators() {
    use s3s::dto::DeleteObjectInput;
    let members = members(3, &["h", "p"], 0).await;
    for key in ["a/near", "k/one", "k/two", "q/far"] {
        put(&members, 0, key, b"doomed").await;
    }
    let node = &members.nodes[0];
    let input = DeleteObjectInput {
        bucket: BUCKET.to_string(),
        key: "k/one".to_string(),
        ..Default::default()
    };
    let delete = request(
        input,
        Method::DELETE,
        members.user_on(0),
        node.bucket().await,
    );
    let output = node.service.delete_object(delete).await.unwrap().output;
    assert_eq!(output.delete_marker, Some(true));
    assert!(output.version_id.is_some());
    let gone = get_error(&members, 1, "k/one").await;
    assert_eq!(*gone.code(), s3s::S3ErrorCode::NoSuchKey);

    let entries = ["a/near", "k/two", "q/far", "k/pinned"].map(|key| BulkDeleteEntry {
        key: key.to_string(),
        version_id: (key == "k/pinned").then(ulid::Ulid::nil),
        if_match: None,
    });
    let info = node.bucket().await;
    let target = (BUCKET, Some(&info));
    let (local, deleted, errors) = (node.service)
        .forward_deletes(
            &Extensions::new(),
            target,
            &members.user_on(0),
            entries.into(),
        )
        .await;
    // A key this node coordinates, and any exact version, stays for the local bulk delete.
    let local: Vec<&str> = local.iter().map(|entry| entry.key.as_str()).collect();
    assert_eq!(local, ["a/near", "k/pinned"]);
    let deleted: Vec<String> = deleted.into_iter().filter_map(|entry| entry.key).collect();
    assert_eq!(deleted, ["k/two", "q/far"]);
    assert!(errors.is_empty());
    for (on, key) in [(1, "k/two"), (2, "q/far")] {
        let gone = get_error(&members, on, key).await;
        assert_eq!(*gone.code(), s3s::S3ErrorCode::NoSuchKey, "{key}");
    }
}

/// Bulk deletes `keys` through node 0 while each has `tag`: the keys deleted and the error codes.
async fn delete_tagged(members: &Members, keys: &[&str], tag: &ETag) -> (Vec<String>, Vec<String>) {
    use s3s::dto::{Delete, DeleteObjectsInput, ObjectIdentifier};
    let node = &members.nodes[0];
    let objects = keys.iter().map(|key| ObjectIdentifier {
        key: key.to_string(),
        e_tag: Some(tag.clone()),
        ..Default::default()
    });
    let input = DeleteObjectsInput::builder()
        .bucket(BUCKET.to_string())
        .delete(Delete {
            objects: objects.collect(),
            quiet: None,
        })
        .build()
        .unwrap();
    let user = members.user_on(0);
    let mut delete = request(input, Method::POST, user, node.bucket().await);
    delete.extensions.insert(DeleteObjectsBody::default());
    let empty = "1B2M2Y8AsgTpgAmY7PhCfg==";
    delete.headers.insert("content-md5", empty.parse().unwrap());
    let output = node.service.delete_objects(delete).await.unwrap().output;
    let deleted = output.deleted.unwrap_or_default().into_iter();
    let errors = output.errors.unwrap_or_default().into_iter();
    (
        deleted.filter_map(|entry| entry.key).collect(),
        errors.filter_map(|error| error.code).collect(),
    )
}

// A bulk delete takes a key only while the ETag named for it holds, for a key of this node and
// for one another member coordinates.
#[tokio::test]
async fn bulk_checks_etag() {
    let members = members(3, &["h", "p"], 0).await;
    let keys = ["a/near", "k/far"];
    let refused = ["PreconditionFailed"; 2];
    for key in keys {
        put(&members, 0, key, b"first").await;
    }
    let stale = read(&members, 0, keys[0]).await.1.e_tag.unwrap();
    for key in keys {
        put(&members, 0, key, b"second").await;
    }
    let (deleted, errors) = delete_tagged(&members, &keys, &stale).await;
    assert!(deleted.is_empty(), "changed keys were deleted: {deleted:?}");
    assert_eq!(errors, refused);
    for key in keys {
        assert_eq!(read(&members, 0, key).await.0, b"second", "{key}");
    }

    let current = read(&members, 0, keys[0]).await.1.e_tag.unwrap();
    let mut deleted = delete_tagged(&members, &keys, &current).await.0;
    deleted.sort();
    assert_eq!(deleted, keys);

    // `*` in the body asks only that the key has a live version.
    let any = ETag::Strong("*".to_string());
    assert_eq!(delete_tagged(&members, &keys, &any).await.1, refused);
    for key in keys {
        put(&members, 0, key, b"third").await;
    }
    assert_eq!(delete_tagged(&members, &keys, &any).await.0.len(), 2);
}

// An unreachable coordinator fails the write at once with the degraded-range hint, and a
// bulk delete reports the key it could not forward instead of dropping it.
#[tokio::test]
async fn unreachable_coordinator_fails() {
    let mut members = members(3, &["h", "p"], 0).await;
    members.nodes[1].stop().await;
    let node = &members.nodes[0];
    let input = PutObjectInput {
        bucket: BUCKET.to_string(),
        key: "k/lost".to_string(),
        content_length: Some(4),
        body: Some(StreamingBlob::from(bytes::Bytes::from_static(b"lost"))),
        ..Default::default()
    };
    let put = request(input, Method::PUT, members.user_on(0), node.bucket().await);
    let error = node.service.put_object(put).await.unwrap_err();
    let code = s3s::S3ErrorCode::Custom("CoordinatorUnreachable".into());
    assert_eq!(*error.code(), code);
    assert_eq!(
        error.status_code(),
        Some(http::StatusCode::SERVICE_UNAVAILABLE)
    );
    let coordinator = members.nodes[1].node_id().to_string();
    assert!(
        error
            .message()
            .is_some_and(|text| text.contains(&coordinator))
    );

    let entries = vec![BulkDeleteEntry {
        key: "k/lost".to_string(),
        version_id: None,
        if_match: None,
    }];
    let info = node.bucket().await;
    let target = (BUCKET, Some(&info));
    let (_, deleted, errors) = (node.service)
        .forward_deletes(&Extensions::new(), target, &members.user_on(0), entries)
        .await;
    assert!(deleted.is_empty());
    assert_eq!(errors.len(), 1);
    assert_eq!(errors[0].key.as_deref(), Some("k/lost"));
    assert_eq!(errors[0].code.as_deref(), Some("CoordinatorUnreachable"));
}

/// Puts `key` through node `on` with `If-None-Match: *`, so only a new key is written.
async fn put_new(members: &Members, on: usize, key: &str) -> s3s::S3Result<()> {
    let node = &members.nodes[on];
    let input = PutObjectInput {
        bucket: BUCKET.to_string(),
        key: key.to_string(),
        content_length: Some(3),
        body: Some(StreamingBlob::from(bytes::Bytes::from_static(b"new"))),
        if_none_match: Some(s3s::dto::ETagCondition::Any),
        ..Default::default()
    };
    let mut put = request(input, Method::PUT, members.user_on(on), node.bucket().await);
    put.headers.insert("if-none-match", "*".parse().unwrap());
    node.service.put_object(put).await.map(|_| ())
}

// `If-None-Match: *` writes only a key without a live version, here and at the coordinator.
#[tokio::test]
async fn put_if_absent() {
    let members = members(3, &["h", "p"], 0).await;
    for key in ["a/local", "k/forwarded"] {
        put_new(&members, 0, key).await.unwrap();
        let taken = put_new(&members, 0, key).await.unwrap_err();
        assert_eq!(*taken.code(), s3s::S3ErrorCode::PreconditionFailed, "{key}");
        assert_eq!(
            taken.status_code(),
            Some(http::StatusCode::PRECONDITION_FAILED)
        );
    }
    // A deleted key takes a new version again.
    let entries = vec![BulkDeleteEntry {
        key: "k/forwarded".to_string(),
        version_id: None,
        if_match: None,
    }];
    let info = members.nodes[0].bucket().await;
    let target = (BUCKET, Some(&info));
    let (_, deleted, errors) = (members.nodes[0].service)
        .forward_deletes(&Extensions::new(), target, &members.user_on(0), entries)
        .await;
    assert!(errors.is_empty() && deleted.len() == 1, "{errors:?}");
    put_new(&members, 0, "k/forwarded").await.unwrap();
}

// The session a key was made in goes with a forwarded write, so the coordinator's rules see it
// there; a key without one, as every earlier key, is still served.
#[tokio::test]
async fn forwards_key_session() {
    use aruna_core::structs::identity::auth::{SessionKind, SessionRef};
    let members = members(3, &["h", "p"], 0).await;
    let rule = "permission == 'write' && request.session.kind == 'assistant'";
    members.deny_on(1, rule).await;
    let node = &members.nodes[0];
    for (kind, refused) in [
        (None, false),
        (Some(SessionKind::Portal), false),
        (Some(SessionKind::Assistant), true),
    ] {
        let mut user = members.user_on(0);
        user.session = kind.map(|kind| SessionRef {
            sid: "01J00000000000000000000000".to_string(),
            kind,
            name: None,
            via: None,
        });
        let input = PutObjectInput {
            bucket: BUCKET.to_string(),
            key: "k/forwarded".to_string(),
            content_length: Some(3),
            body: Some(StreamingBlob::from(bytes::Bytes::from_static(b"new"))),
            ..Default::default()
        };
        let put = request(input, Method::PUT, user, node.bucket().await);
        let answer = node.service.put_object(put).await.map(drop);
        let code = answer.err().map(|error| error.code().clone());
        let expected = refused.then_some(s3s::S3ErrorCode::AccessDenied);
        assert_eq!(code, expected, "a key made in {kind:?}");
    }
}

// Every member checks the caller on its own node path: a grant for this node only is
// refused by the coordinator, and the answer says that node globs fix it.
#[tokio::test]
async fn node_grant_refused() {
    use aruna_core::structs::identity::auth::{PathRestriction, Permission};
    use aruna_core::structs::storage::blob::bucket_permission_path;
    let members = members(3, &["h", "p"], 0).await;
    let node = &members.nodes[0];
    let mut user = members.user_on(0);
    let root = bucket_permission_path(members.realm_id, members.group_id, node.node_id(), BUCKET);
    user.path_restrictions = Some(vec![PathRestriction {
        pattern: format!("{root}/**"),
        permission: Permission::WRITE,
    }]);
    let input = PutObjectInput {
        bucket: BUCKET.to_string(),
        key: "k/denied".to_string(),
        content_length: Some(1),
        body: Some(StreamingBlob::from(bytes::Bytes::from_static(b"x"))),
        ..Default::default()
    };
    let put = request(input, Method::PUT, user, node.bucket().await);
    let error = node.service.put_object(put).await.unwrap_err();
    assert_eq!(error.status_code(), Some(http::StatusCode::FORBIDDEN));
    assert!(
        error
            .message()
            .is_some_and(|text| text.contains("node glob"))
    );
}

/// A copy of `source` to `dest` sent to node `on`, with the copy source header a client sets.
async fn copy(
    members: &Members,
    on: usize,
    (source, dest): (&str, &str),
    metadata: Option<(&str, &str)>,
) -> s3s::S3Result<s3s::dto::CopyObjectOutput> {
    copy_as(
        members,
        (on, members.user_on(on)),
        (source, dest),
        metadata,
        None,
    )
    .await
}

/// A copy like [`copy`], signed by `user`.
async fn copy_as(
    members: &Members,
    (on, user): (usize, UserAccess),
    (source, dest): (&str, &str),
    metadata: Option<(&str, &str)>,
    expected: Option<ETag>,
) -> s3s::S3Result<s3s::dto::CopyObjectOutput> {
    use s3s::dto::{CopyObjectInput, CopySource, MetadataDirective};
    let node = &members.nodes[on];
    let mut input = CopyObjectInput::builder()
        .bucket(BUCKET.to_string())
        .key(dest.to_string())
        .copy_source(CopySource::Bucket {
            bucket: BUCKET.into(),
            key: source.into(),
            version_id: None,
        })
        .if_match(expected.clone().map(ETagCondition::ETag))
        .build()
        .unwrap();
    if let Some((name, value)) = metadata {
        input.metadata_directive = Some(MetadataDirective::from_static(MetadataDirective::REPLACE));
        input.metadata = Some(std::collections::HashMap::from([(
            name.to_string(),
            value.to_string(),
        )]));
    }
    let mut copy = request(input, Method::PUT, user, node.bucket().await);
    let header = format!("{BUCKET}/{source}");
    copy.headers
        .insert("x-amz-copy-source", header.parse().unwrap());
    if let Some(tag) = expected {
        copy.headers
            .insert("if-match", tag.to_http_header().unwrap());
    }
    node.service
        .copy_object(copy)
        .await
        .map(|response| response.output)
}

/// The body and metadata `key` holds on node `on`.
async fn read(members: &Members, on: usize, key: &str) -> (Vec<u8>, s3s::dto::GetObjectOutput) {
    let node = &members.nodes[on];
    let get = request(
        get_input(key),
        Method::GET,
        members.user_on(on),
        node.bucket().await,
    );
    let mut output = node.service.get_object(get).await.unwrap().output;
    let body = body_of(output.body.take()).await;
    (body, output)
}

/// The origin the version of `key` on node `on` records.
async fn origin_of(
    members: &Members,
    on: usize,
    key: &str,
) -> Option<aruna_core::structs::storage::origin::VersionOrigin> {
    let node = &members.nodes[on];
    let local = (members.realm_id, node.node_id());
    let view = aruna_runner::driver::drive(
        aruna_ops_data::transfer::origin::ReadOriginOperation::new(local.0, BUCKET, key, None),
        &node.context,
    )
    .await
    .unwrap();
    view.origin
}

fn global_copy(
    members: &Members,
    version: &str,
) -> Option<aruna_core::structs::storage::origin::VersionOrigin> {
    use aruna_core::structs::storage::global_id::GlobalId;
    use aruna_core::structs::storage::origin::{OriginVersion, VersionOrigin};
    Some(VersionOrigin::Copy {
        from: OriginVersion::Global(GlobalId::Version {
            realm_id: members.realm_id,
            version_id: version.parse().unwrap(),
        }),
        job_id: None,
    })
}

// A member keeping the source streams it to the destination's coordinator, which records
// the copy's origin and the replaced metadata as a local copy would.
#[tokio::test]
async fn copy_streams_source() {
    let members = members(3, &["h", "p"], 0).await;
    let source = put(&members, 0, "a/src", b"streamed").await;
    let output = copy(&members, 0, ("a/src", "k/dst"), Some(("lab", "spire")))
        .await
        .unwrap();
    assert_eq!(
        output.copy_source_version_id.as_deref(),
        Some(source.as_str())
    );
    let (body, read) = read(&members, 1, "k/dst").await;
    assert_eq!(body, b"streamed");
    assert_eq!(read.version_id, output.version_id);
    let metadata = read.metadata.unwrap_or_default();
    assert_eq!(metadata.get("lab").map(String::as_str), Some("spire"));
    assert_eq!(
        origin_of(&members, 1, "k/dst").await,
        global_copy(&members, &source)
    );
}

// A copy signed with a run's workspace credential records the run, on every copy path.
#[tokio::test]
async fn copy_records_run() {
    use aruna_core::structs::execution::job::identity::JobId;
    use aruna_core::structs::execution::job::local::workspace_credential_id;
    use aruna_core::structs::storage::origin::VersionOrigin;
    let members = members(3, &["h", "p"], 0).await;
    let job_id = JobId::from_bytes([7; 16]);
    let user = UserAccess {
        access_key: workspace_credential_id(job_id),
        ..members.user_on(0)
    };
    // The source sorts into a range this member, the coordinator or only a holder keeps.
    for (source, dest) in [("a/src", "k/a"), ("k/src", "k/k"), ("q/src", "k/q")] {
        let version = put(&members, 0, source, b"run").await;
        copy_as(&members, (0, user.clone()), (source, dest), None, None)
            .await
            .unwrap();
        let Some(VersionOrigin::Copy { job_id: run, .. }) = origin_of(&members, 1, dest).await
        else {
            panic!("{dest} records its copy");
        };
        assert_eq!(
            run,
            Some(ulid::Ulid::from_bytes([7; 16])),
            "{source} {version}"
        );
    }
}

// When only the destination's coordinator keeps the source, it copies from its own records.
#[tokio::test]
async fn copy_delegated_coordinator() {
    let members = members(3, &["h", "p"], 0).await;
    let source = put(&members, 0, "k/src", b"delegated").await;
    let output = copy(&members, 0, ("k/src", "k/dst"), None).await.unwrap();
    assert_eq!(
        output.copy_source_version_id.as_deref(),
        Some(source.as_str())
    );
    assert!(
        output
            .copy_object_result
            .and_then(|result| result.e_tag)
            .is_some()
    );
    let (body, read) = read(&members, 1, "k/dst").await;
    assert_eq!(body, b"delegated");
    assert_eq!(read.version_id, output.version_id);
}

// A source neither this member nor the coordinator keeps is read through its holder and
// relayed, still recorded as a copy of that exact version.
#[tokio::test]
async fn copy_relays_holder() {
    let members = members(3, &["h", "p"], 0).await;
    let source = put(&members, 0, "q/src", b"relayed").await;
    let output = copy(&members, 0, ("q/src", "k/dst"), None).await.unwrap();
    assert_eq!(
        output.copy_source_version_id.as_deref(),
        Some(source.as_str())
    );
    let (body, _) = read(&members, 1, "k/dst").await;
    assert_eq!(body, b"relayed");
    assert_eq!(
        origin_of(&members, 1, "k/dst").await,
        global_copy(&members, &source)
    );
}

#[tokio::test]
async fn copy_matches_destination() {
    let members = members(3, &["h", "p"], 0).await;
    for (on, source, dest) in [
        (0, "a/src", "k/streamed"),
        (0, "k/src", "k/delegated"),
        (0, "q/src", "k/relayed"),
        (1, "k/src", "k/local"),
    ] {
        put(&members, on, source, b"source").await;
        let previous = put(&members, on, dest, b"destination").await;
        let (_, head) = read(&members, 1, dest).await;
        let user = (on, members.user_on(on));
        let error = copy_as(
            &members,
            user.clone(),
            (source, dest),
            None,
            Some(ETag::Strong("wrong".into())),
        )
        .await
        .unwrap_err();
        assert_eq!(
            *error.code(),
            s3s::S3ErrorCode::PreconditionFailed,
            "{dest}"
        );
        assert_eq!(
            read(&members, 1, dest).await.1.version_id.as_deref(),
            Some(previous.as_str())
        );
        let copied = copy_as(
            &members,
            user,
            (source, dest),
            None,
            Some(head.e_tag.unwrap()),
        )
        .await
        .unwrap();
        let (body, head) = read(&members, 1, dest).await;
        assert_eq!(head.version_id, copied.version_id);
        assert_eq!(body, b"source");
    }
}

// A copy this member writes itself needs the source here; the refusal names who keeps it.
#[tokio::test]
async fn copy_source_elsewhere() {
    let members = members(3, &["h", "p"], 0).await;
    put(&members, 0, "k/src", b"far").await;
    let error = copy(&members, 0, ("k/src", "a/dst"), None)
        .await
        .unwrap_err();
    assert_eq!(
        *error.code(),
        s3s::S3ErrorCode::Custom("CopySourceNotHeld".into())
    );
    assert_eq!(
        error.status_code(),
        Some(http::StatusCode::SERVICE_UNAVAILABLE)
    );
    let holder = members.nodes[1].node_id().to_string();
    assert!(error.message().is_some_and(|text| text.contains(&holder)));
}

/// A request for `key` whose URI carries `query`, as forwarded multipart calls read it.
fn at<T>(mut request: S3Request<T>, key: &str, query: &str) -> S3Request<T> {
    request.uri = format!("/{BUCKET}/{key}?{query}").parse().unwrap();
    request
}

fn upload_query(upload_id: &str) -> String {
    let encoded: String = url::form_urlencoded::byte_serialize(upload_id.as_bytes()).collect();
    format!("uploadId={encoded}")
}

/// Opens an upload of `key` through node `on` and returns the id clients see.
async fn create_upload(members: &Members, on: usize, key: &str) -> String {
    use s3s::dto::CreateMultipartUploadInput;
    let node = &members.nodes[on];
    let input = CreateMultipartUploadInput {
        bucket: BUCKET.to_string(),
        key: key.to_string(),
        ..Default::default()
    };
    let user = members.user_on(on);
    let create = at(
        request(input, Method::POST, user, node.bucket().await),
        key,
        "uploads",
    );
    let output = node.service.create_multipart_upload(create).await.unwrap();
    output.output.upload_id.expect("an upload id")
}

/// Opens an upload of `key` through node `on` with a composite SHA256 checksum.
async fn create_checked(
    members: &Members,
    on: usize,
    key: &str,
) -> s3s::dto::CreateMultipartUploadOutput {
    use s3s::dto::{ChecksumAlgorithm, ChecksumType, CreateMultipartUploadInput};
    let node = &members.nodes[on];
    let input = CreateMultipartUploadInput {
        bucket: BUCKET.to_string(),
        key: key.to_string(),
        checksum_algorithm: Some(ChecksumAlgorithm::from_static(ChecksumAlgorithm::SHA256)),
        checksum_type: Some(ChecksumType::from_static(ChecksumType::COMPOSITE)),
        ..Default::default()
    };
    let user = members.user_on(on);
    let mut create = at(
        request(input, Method::POST, user, node.bucket().await),
        key,
        "uploads",
    );
    create.headers.insert(
        "x-amz-checksum-algorithm",
        http::HeaderValue::from_static("SHA256"),
    );
    create.headers.insert(
        "x-amz-checksum-type",
        http::HeaderValue::from_static("COMPOSITE"),
    );
    let output = node.service.create_multipart_upload(create).await.unwrap();
    output.output
}

/// The part numbers and sizes node `on` lists for an upload.
async fn listed(members: &Members, on: usize, key: &str, upload_id: &str) -> Vec<(i32, i64)> {
    let parts = parts_of(members, on, key, upload_id).await.parts;
    (parts.unwrap_or_default().into_iter())
        .map(|part| (part.part_number.unwrap(), part.size.unwrap()))
        .collect()
}

/// The ListParts answer node `on` gives for an upload.
async fn parts_of(
    members: &Members,
    on: usize,
    key: &str,
    upload_id: &str,
) -> s3s::dto::ListPartsOutput {
    use s3s::dto::ListPartsInput;
    let node = &members.nodes[on];
    let input = ListPartsInput {
        bucket: BUCKET.to_string(),
        key: key.to_string(),
        upload_id: upload_id.to_string(),
        ..Default::default()
    };
    let list = request(input, Method::GET, members.user_on(on), node.bucket().await);
    let output = node
        .service
        .list_parts(at(list, key, &upload_query(upload_id)))
        .await;
    output.unwrap().output
}

/// The open uploads under `prefix` that node `on` lists.
async fn open_uploads(
    members: &Members,
    on: usize,
    prefix: &str,
) -> s3s::dto::ListMultipartUploadsOutput {
    use s3s::dto::ListMultipartUploadsInput;
    let node = &members.nodes[on];
    let input = ListMultipartUploadsInput {
        bucket: BUCKET.to_string(),
        prefix: Some(prefix.to_string()),
        ..Default::default()
    };
    let list = request(input, Method::GET, members.user_on(on), node.bucket().await);
    let output = node.service.list_multipart_uploads(list).await.unwrap();
    output.output
}

// An upload of a key another member coordinates lives there: its creation, parts, listing
// and completion all go to the coordinator, and the completed object is its version.
#[tokio::test]
async fn upload_completes_remotely() {
    use s3s::dto::UploadPartInput;
    use s3s::dto::{CompleteMultipartUploadInput, CompletedMultipartUpload, CompletedPart};
    use s3s::dto::{CreateMultipartUploadOutput, ListPartsOutput};
    let members = members(3, &["h", "p"], 0).await;
    let key = "k/big";
    let previous = put(&members, 0, key, b"before completion").await;
    let (_, head) = read(&members, 1, key).await;
    let upload_id = create_upload(&members, 0, key).await;
    let node = &members.nodes[0];
    let input = UploadPartInput {
        bucket: BUCKET.to_string(),
        key: key.to_string(),
        upload_id: upload_id.clone(),
        part_number: 1,
        content_length: Some(5),
        body: Some(StreamingBlob::from(bytes::Bytes::from_static(b"parts"))),
        ..Default::default()
    };
    let query = format!("partNumber=1&{}", upload_query(&upload_id));
    let part = request(input, Method::PUT, members.user_on(0), node.bucket().await);
    let part = node
        .service
        .upload_part(at(part, key, &query))
        .await
        .unwrap()
        .output;
    let e_tag = part.e_tag.expect("the coordinator names the part's ETag");
    assert_eq!(listed(&members, 0, key, &upload_id).await, [(1, 5)]);

    let input = CompleteMultipartUploadInput {
        bucket: BUCKET.to_string(),
        key: key.to_string(),
        upload_id: upload_id.clone(),
        multipart_upload: Some(CompletedMultipartUpload {
            parts: Some(vec![CompletedPart {
                part_number: Some(1),
                e_tag: Some(e_tag),
                ..Default::default()
            }]),
        }),
        ..Default::default()
    };
    let mut complete = request(
        input.clone(),
        Method::POST,
        members.user_on(0),
        node.bucket().await,
    );
    let wrong = ETag::Strong("wrong".into());
    complete.input.if_match = Some(ETagCondition::ETag(wrong.clone()));
    complete
        .headers
        .insert("if-match", wrong.to_http_header().unwrap());
    let error = node
        .service
        .complete_multipart_upload(at(complete, key, &upload_query(&upload_id)))
        .await
        .unwrap_err();
    assert_eq!(*error.code(), s3s::S3ErrorCode::PreconditionFailed);
    assert_eq!(
        read(&members, 1, key).await.1.version_id.as_deref(),
        Some(previous.as_str())
    );

    let mut complete = request(input, Method::POST, members.user_on(0), node.bucket().await);
    let tag = head.e_tag.unwrap();
    complete.input.if_match = Some(ETagCondition::ETag(tag.clone()));
    complete
        .headers
        .insert("if-match", tag.to_http_header().unwrap());
    let complete = at(complete, key, &upload_query(&upload_id));
    let output = node
        .service
        .complete_multipart_upload(complete)
        .await
        .unwrap()
        .output;
    assert_eq!(output.key.as_deref(), Some(key));
    let (body, read) = read(&members, 1, key).await;
    assert_eq!(body, b"parts");
    assert_eq!(read.version_id, output.version_id);

    // Answers through another member carry the checksum fields the coordinator answers.
    let checked = "k/checked";
    let forwarded = create_checked(&members, 0, checked).await;
    assert!(forwarded.checksum_algorithm.is_some());
    let upload_id = forwarded.upload_id.clone().expect("an upload id");
    let direct = create_checked(&members, 1, "k/direct").await;
    let unnamed = |output: CreateMultipartUploadOutput| CreateMultipartUploadOutput {
        key: None,
        upload_id: None,
        ..output
    };
    assert_eq!(unnamed(forwarded), unnamed(direct));
    let direct = parts_of(&members, 1, checked, &upload_id).await;
    assert!(direct.checksum_algorithm.is_some());
    // The forwarded part listing does not carry the initiator, owner and storage class.
    let expected = ListPartsOutput {
        initiator: None,
        owner: None,
        storage_class: None,
        ..direct
    };
    assert_eq!(parts_of(&members, 0, checked, &upload_id).await, expected);
    let forwarded = open_uploads(&members, 0, checked).await;
    let uploads = forwarded.uploads.clone().unwrap_or_default();
    assert_eq!(uploads.len(), 1);
    assert!(uploads[0].checksum_algorithm.is_some());
    assert_eq!(forwarded, open_uploads(&members, 1, checked).await);
}

// Parts copied into a remote upload take each copy path: streamed from this member, relayed
// from the holder, or copied by the coordinator itself; an aborted upload is gone there.
#[tokio::test]
async fn part_copy_paths() {
    use s3s::dto::{AbortMultipartUploadInput, CopySource, UploadPartCopyInput};
    let members = members(3, &["h", "p"], 0).await;
    for (key, body) in [
        ("a/src", &b"near"[..]),
        ("q/src", b"farther"),
        ("k/src", b"own"),
    ] {
        put(&members, 0, key, body).await;
    }
    let key = "k/copied";
    let upload_id = create_upload(&members, 0, key).await;
    let node = &members.nodes[0];
    for (number, source) in [(1, "a/src"), (2, "q/src"), (3, "k/src")] {
        let mut input = UploadPartCopyInput::builder()
            .bucket(BUCKET.to_string())
            .key(key.to_string())
            .copy_source(CopySource::Bucket {
                bucket: BUCKET.into(),
                key: source.into(),
                version_id: None,
            })
            .part_number(number)
            .upload_id(upload_id.clone())
            .build()
            .unwrap();
        input.part_number = number;
        let query = format!("partNumber={number}&{}", upload_query(&upload_id));
        let mut copy = at(
            request(input, Method::PUT, members.user_on(0), node.bucket().await),
            key,
            &query,
        );
        let header = format!("{BUCKET}/{source}");
        copy.headers
            .insert("x-amz-copy-source", header.parse().unwrap());
        let output = node.service.upload_part_copy(copy).await.unwrap().output;
        // The completion of an upload with a composite SHA256 has to name each part's checksum.
        let part = output.copy_part_result.expect("a part result");
        assert!(part.checksum_sha256.is_some(), "{source}");
    }
    assert_eq!(
        listed(&members, 0, key, &upload_id).await,
        [(1, 4), (2, 7), (3, 3)]
    );

    let input = AbortMultipartUploadInput {
        bucket: BUCKET.to_string(),
        key: key.to_string(),
        upload_id: upload_id.clone(),
        ..Default::default()
    };
    let abort = request(
        input,
        Method::DELETE,
        members.user_on(0),
        node.bucket().await,
    );
    let abort = at(abort, key, &upload_query(&upload_id));
    node.service.abort_multipart_upload(abort).await.unwrap();
    let coordinator = &members.nodes[1];
    let input = s3s::dto::ListPartsInput {
        bucket: BUCKET.to_string(),
        key: key.to_string(),
        upload_id: upload_id.clone(),
        ..Default::default()
    };
    let list = request(
        input,
        Method::GET,
        members.user_on(1),
        coordinator.bucket().await,
    );
    let error = coordinator.service.list_parts(list).await.unwrap_err();
    assert_eq!(*error.code(), s3s::S3ErrorCode::NoSuchUpload);
}

/// Encrypts `bucket` on node `on` alone.
async fn seal_bucket(members: &Members, on: usize, bucket: &str) {
    use s3s::dto::{PutBucketEncryptionInput, ServerSideEncryptionConfiguration};
    use s3s::dto::{ServerSideEncryption, ServerSideEncryptionByDefault, ServerSideEncryptionRule};
    let node = &members.nodes[on];
    let rule = ServerSideEncryptionRule {
        apply_server_side_encryption_by_default: Some(ServerSideEncryptionByDefault {
            sse_algorithm: ServerSideEncryption::from_static(ServerSideEncryption::AES256),
            kms_master_key_id: None,
        }),
        ..Default::default()
    };
    let input = PutBucketEncryptionInput::builder()
        .bucket(bucket.to_string())
        .server_side_encryption_configuration(ServerSideEncryptionConfiguration {
            rules: vec![rule],
        })
        .build()
        .unwrap();
    let enable = request(input, Method::PUT, members.user_on(on), node.bucket().await);
    node.service.put_bucket_encryption(enable).await.unwrap();
}

/// A copy source: its bucket, key and version.
type Source<'a> = (&'a str, &'a str, Option<&'a str>);

fn copy_source((bucket, key, version): Source<'_>) -> s3s::dto::CopySource {
    s3s::dto::CopySource::Bucket {
        bucket: bucket.into(),
        key: key.into(),
        version_id: version.map(Into::into),
    }
}

/// Whether a copy was refused for losing its encryption.
fn downgrade_refused(answer: s3s::S3Result<()>) -> bool {
    let text = "Copying from an encrypted bucket into an unencrypted bucket is not allowed.";
    match answer {
        Ok(()) => false,
        Err(error) if (error.message()).is_some_and(|message| message.contains(text)) => true,
        Err(error) => panic!("{error:?}"),
    }
}

/// Copies `source` through node `on` into the folder `dest`, whole and as a part, and returns
/// whether each was refused for losing its encryption.
async fn refused_copies(
    members: &Members,
    (on, dest): (usize, &str),
    source: Source<'_>,
) -> [bool; 2] {
    let (node, user) = (&members.nodes[on], members.user_on(on));
    let copy = s3s::dto::CopyObjectInput::builder()
        .bucket(BUCKET.to_string())
        .key(format!("{dest}/whole"))
        .copy_source(copy_source(source))
        .build()
        .unwrap();
    let copy = request(copy, Method::PUT, user, node.bucket().await);
    let whole = node.service.copy_object(copy).await.map(drop);
    let part = refused_part(members, (on, dest), source).await;
    [downgrade_refused(whole), part]
}

/// The part of [`refused_copies`].
async fn refused_part(members: &Members, (on, dest): (usize, &str), source: Source<'_>) -> bool {
    let (node, user) = (&members.nodes[on], members.user_on(on));
    let key = format!("{dest}/parts");
    let part = s3s::dto::UploadPartCopyInput::builder()
        .bucket(BUCKET.to_string())
        .key(key.clone())
        .copy_source(copy_source(source))
        .part_number(1)
        .upload_id(create_upload(members, on, &key).await)
        .build()
        .unwrap();
    let part = request(part, Method::PUT, user, node.bucket().await);
    downgrade_refused(node.service.upload_part_copy(part).await.map(drop))
}

// A source of an encrypted bucket is streamed to the coordinator of an unencrypted one neither
// whole nor as a part, as a copy on one node refuses it.
#[tokio::test]
async fn refuses_encrypted_source() {
    let members = members(2, &["h"], 0).await;
    let (node, user) = (&members.nodes[0], members.user_on(0));
    let (owner, group) = (user.user_identity, members.group_id);
    aruna_runner::testing::seed_bucket(&node.context, "sealed", group, owner, vec![]).await;
    seal_bucket(&members, 0, "sealed").await;
    let sealed = aruna_core::bucket_read::GetBucketOperation::new("sealed".to_string());
    let sealed = aruna_runner::driver::drive(sealed, &node.context).await;
    let input = PutObjectInput {
        bucket: "sealed".to_string(),
        key: "src".to_string(),
        content_length: Some(6),
        body: Some(StreamingBlob::from(bytes::Bytes::from_static(b"secret"))),
        ..Default::default()
    };
    let put = request(input, Method::PUT, user, sealed.unwrap());
    node.service.put_object(put).await.unwrap();
    let refused = refused_copies(&members, (0, "k"), ("sealed", "src", None)).await;
    assert_eq!(refused, [true; 2]);
}

// Each member encrypts its bucket on its own: the one that reads the source and the one that
// writes the copy decide, whatever the one between them knows.
#[tokio::test]
async fn reading_member_decides() {
    let mut refused = Vec::new();
    for (key, sealed) in [("a/src", &[0][..]), ("q/src", &[2]), ("q/src", &[1, 2])] {
        let members = members(3, &["h", "p"], 0).await;
        for on in sealed {
            seal_bucket(&members, *on, BUCKET).await;
        }
        put(&members, 0, key, b"secret").await;
        refused.push(refused_copies(&members, (0, "k"), (BUCKET, key, None)).await);
    }
    // Streamed from the member asked, passed on from a holder, and into an encrypted bucket.
    assert_eq!(refused, [[true; 2], [true; 2], [false; 2]]);

    // Node 3 has only the record of the source, whose bytes node 2 holds: it streams the copy,
    // node 0 reads the source through it, and it writes a part of the copy itself.
    use aruna_core::structs::storage::distribution::DataStrategy::{CopyOnUse, Stream};
    for (strategy, sealed, passed, own) in [
        (Stream, &[][..], [false; 2], false),
        (Stream, &[2], [true; 2], true),
        (CopyOnUse, &[2], [true; 2], true),
        (Stream, &[1, 2], [false; 2], true),
    ] {
        let members = members(4, &["h", "p", "t"], 1).await;
        for on in sealed {
            seal_bucket(&members, *on, BUCKET).await;
        }
        let version = put(&members, 2, "q/src", b"secret").await;
        let record = ("q/src", version.as_str());
        members
            .keep_record((2, 3, strategy), record, b"secret")
            .await;
        let source = (BUCKET, "q/src", Some(version.as_str()));
        let streamed = refused_copies(&members, (3, "k"), source).await;
        let relayed = refused_copies(&members, (0, "k"), source).await;
        let written = refused_part(&members, (3, "t"), source).await;
        let case = format!("{strategy:?} with {sealed:?} encrypted");
        assert_eq!(
            (streamed, relayed, written),
            (passed, passed, own),
            "{case}"
        );
    }
}

/// One merged object page through node `on`: keys, prefixes and the next token.
async fn page(
    members: &Members,
    on: usize,
    input: s3s::dto::ListObjectsV2Input,
) -> s3s::S3Result<(Vec<String>, Vec<String>, Option<String>)> {
    let node = &members.nodes[on];
    let list = request(input, Method::GET, members.user_on(on), node.bucket().await);
    let output = node.service.list_objects_v2(list).await?.output;
    let keys = (output.contents.unwrap_or_default().into_iter())
        .filter_map(|object| object.key)
        .collect();
    let prefixes = (output.common_prefixes.unwrap_or_default().into_iter())
        .filter_map(|group| group.prefix)
        .collect();
    Ok((keys, prefixes, output.next_continuation_token))
}

fn list_input(max_keys: i32) -> s3s::dto::ListObjectsV2Input {
    s3s::dto::ListObjectsV2Input {
        bucket: BUCKET.to_string(),
        max_keys: Some(max_keys),
        ..Default::default()
    }
}

const SPREAD: [&str; 5] = ["a/1", "a/2", "k/1", "q/1", "q/2"];

// A listing merges every range in key order, local and remote, and its token resumes the
// next page exactly after the last key, across range bounds.
#[tokio::test]
async fn listing_merges_ranges() {
    let members = members(3, &["h", "p"], 0).await;
    for key in SPREAD {
        put(&members, 0, key, key.as_bytes()).await;
    }
    let (keys, _, next) = page(&members, 0, list_input(100)).await.unwrap();
    assert_eq!(keys, SPREAD);
    assert_eq!(next, None);

    let mut seen = Vec::new();
    let mut token = None;
    loop {
        let input = s3s::dto::ListObjectsV2Input {
            continuation_token: token.clone(),
            ..list_input(2)
        };
        let (keys, _, next) = page(&members, 0, input).await.unwrap();
        assert!(keys.len() <= 2);
        seen.extend(keys);
        match next {
            Some(next) => token = Some(next),
            None => break,
        }
    }
    assert_eq!(seen, SPREAD);

    let after = s3s::dto::ListObjectsV2Input {
        start_after: Some("k/1".to_string()),
        ..list_input(100)
    };
    let (keys, _, _) = page(&members, 0, after).await.unwrap();
    assert_eq!(keys, ["q/1", "q/2"]);
}

/// Writes a link at `key` on member `on` to a target in a group the user cannot read.
async fn hidden_link(members: &Members, on: usize, key: &str) {
    use aruna_core::structs::storage::link::LinkTarget;
    use aruna_core::structs::storage::replication::VersionedObjectArn;
    use aruna_ops_data::s3::object::reference::{ReferenceWrite, WriteReferenceOperation};
    let node = &members.nodes[on];
    let target = LinkTarget {
        arn: VersionedObjectArn {
            realm_id: members.realm_id,
            node_id: node.node_id(),
            bucket: "other".to_string(),
            key: "x".to_string(),
            version: ulid::Ulid::from_parts(5, 5),
        },
        group_id: ulid::Ulid::from_parts(9, 9),
    };
    let write = ReferenceWrite {
        job_id: None,
        preassigned_version_id: None,
        group_id: members.group_id,
        user_id: members.user.user_identity,
        realm_id: members.realm_id,
        node_id: node.node_id(),
        bucket: BUCKET.to_string(),
        key: key.to_string(),
        expected_bucket: None,
        version_source: target.binding(),
        metadata: aruna_core::structs::execution::source_access::SourceMetadata {
            content_length: 1,
            content_type: None,
            etag: Some(target.arn.version.to_string()),
            last_modified: None,
            source_version: None,
            digests: Default::default(),
        },
        inherited_policies: Vec::new(),
        connector_guard: None,
        restrictions: None,
        mirror_guards: Vec::new(),
    };
    aruna_runner::driver::drive(
        WriteReferenceOperation::new(write, std::time::SystemTime::now(), ulid::Ulid::generate()),
        &node.context,
    )
    .await
    .unwrap();
}

// A range that starts with more hidden entries than one request examines goes on from the
// sealed cursor of its member, here and on another member, so the merged listing completes.
#[tokio::test]
async fn passes_hidden_runs() {
    use aruna_ops_data::s3::object::visible::SCAN_BUDGET;
    let members = members(3, &["h", "p"], 0).await;
    for key in ["a/1", "k/zz", "q/1"] {
        put(&members, 0, key, key.as_bytes()).await;
    }
    for index in 0..=SCAN_BUDGET {
        hidden_link(&members, 0, &format!("b/{index:05}")).await;
        hidden_link(&members, 1, &format!("k/{index:05}")).await;
    }
    let (mut seen, mut token) = (Vec::new(), None);
    for _ in 0..8 {
        let input = s3s::dto::ListObjectsV2Input {
            continuation_token: token.take(),
            ..list_input(100)
        };
        let (keys, _, next) = page(&members, 0, input).await.unwrap();
        seen.extend(keys);
        match next {
            Some(next) => token = Some(next),
            None => break,
        }
    }
    assert_eq!(seen, ["a/1", "k/zz", "q/1"]);
}

/// Node 2 copies range [h, p), which node 1 coordinates and which starts with more hidden
/// links than one request examines. Node 1 is down, so node 2 lists its copy and seals there.
async fn sealed_copy() -> (Members, String) {
    use aruna_ops_data::s3::object::visible::SCAN_BUDGET;
    let mut members = members(3, &["h", "p"], 1).await;
    put(&members, 0, "k/zz", b"k").await;
    for index in 0..=SCAN_BUDGET {
        hidden_link(&members, 1, &format!("k/{index:05}")).await;
    }
    copy_rows(&members, 1, 2).await;
    members.nodes[1].stop().await;
    let input = s3s::dto::ListObjectsV2Input {
        prefix: Some("k/".to_string()),
        ..list_input(100)
    };
    let (keys, _, next) = page(&members, 2, input).await.unwrap();
    assert!(keys.is_empty());
    (members, next.expect("the copy sealed its range"))
}

// A copy that sealed its range is asked as a copy again, so the listing goes on through
// another member while the coordinator is down.
#[tokio::test]
async fn sealed_copy_continues() {
    let (members, token) = sealed_copy().await;
    let input = s3s::dto::ListObjectsV2Input {
        prefix: Some("k/".to_string()),
        continuation_token: Some(token),
        ..list_input(100)
    };
    let (keys, _, next) = page(&members, 0, input).await.unwrap();
    assert_eq!((keys, next), (vec!["k/zz".to_string()], None));
}

// A range resumed at a copy is marked stale like the page that first listed the copy, on
// the copy itself and through another member.
#[tokio::test]
async fn resumed_copy_stale() {
    let (members, token) = sealed_copy().await;
    for on in [2, 0] {
        let node = &members.nodes[on];
        let input = s3s::dto::ListObjectsV2Input {
            prefix: Some("k/".to_string()),
            continuation_token: Some(token.clone()),
            ..list_input(100)
        };
        let list = request(input, Method::GET, members.user_on(on), node.bucket().await);
        let answer = node.service.list_objects_v2(list).await.unwrap();
        assert!(answer.headers.get(STALE_HEADER).is_some(), "node {on}");
    }
}

// A ListObjects marker that happens to equal a ListObjectsV2 token is a plain key, so the
// listing starts after it instead of from the first key.
#[tokio::test]
async fn marker_stays_key() {
    use s3s::dto::ListObjectsInput;
    let members = members(3, &["h", "p"], 0).await;
    for key in ["!a", "~z"] {
        put(&members, 0, key, key.as_bytes()).await;
    }
    let (keys, _, token) = page(&members, 0, list_input(1)).await.unwrap();
    assert_eq!(keys, ["!a"]);
    let node = &members.nodes[0];
    let input = ListObjectsInput {
        bucket: BUCKET.to_string(),
        marker: token,
        ..Default::default()
    };
    let list = request(input, Method::GET, members.user_on(0), node.bucket().await);
    let output = node.service.list_objects(list).await.unwrap().output;
    let keys: Vec<String> = (output.contents.unwrap_or_default().into_iter())
        .filter_map(|object| object.key)
        .collect();
    assert_eq!(keys, ["~z"]);
}

// Prefixes group keys across ranges once each, and a token of another query is refused.
#[tokio::test]
async fn listing_groups_prefixes() {
    let members = members(3, &["h", "p"], 0).await;
    for key in SPREAD {
        put(&members, 0, key, key.as_bytes()).await;
    }
    let grouped = s3s::dto::ListObjectsV2Input {
        delimiter: Some("/".to_string()),
        ..list_input(100)
    };
    let (keys, prefixes, _) = page(&members, 0, grouped).await.unwrap();
    assert!(keys.is_empty());
    assert_eq!(prefixes, ["a/", "k/", "q/"]);

    let (_, _, token) = page(&members, 0, list_input(1)).await.unwrap();
    let other = s3s::dto::ListObjectsV2Input {
        prefix: Some("q/".to_string()),
        continuation_token: token,
        ..list_input(1)
    };
    let error = page(&members, 0, other).await.unwrap_err();
    assert_eq!(*error.code(), s3s::S3ErrorCode::InvalidArgument);
}

// A folder that lies in two ranges is listed once, and the files after it follow.
#[tokio::test]
async fn resumes_split_folder() {
    let members = members(2, &["d/m"], 0).await;
    for key in ["d/a", "d/z", "e"] {
        put(&members, 0, key, key.as_bytes()).await;
    }
    for on in [0, 1] {
        let input = |token| s3s::dto::ListObjectsV2Input {
            delimiter: Some("/".to_string()),
            continuation_token: token,
            ..list_input(1)
        };
        let (_, prefixes, token) = page(&members, on, input(None)).await.unwrap();
        assert_eq!(prefixes, ["d/"]);
        assert!(token.is_some());
        let (keys, prefixes, next) = page(&members, on, input(token)).await.unwrap();
        assert_eq!(keys, ["e"]);
        assert!(prefixes.is_empty());
        assert!(next.is_none());
    }
}

// A limit of zero finishes immediately with no continuation token or markers.
#[tokio::test]
async fn zero_limit_completes() {
    use s3s::dto::ListObjectVersionsInput;
    let members = members(3, &["h", "p"], 0).await;
    put(&members, 0, "a/1", b"one").await;
    let (keys, prefixes, token) = page(&members, 0, list_input(0)).await.unwrap();
    assert!(keys.is_empty());
    assert!(prefixes.is_empty());
    assert_eq!(token, None);

    let node = &members.nodes[0];
    let input = ListObjectVersionsInput {
        bucket: BUCKET.to_string(),
        max_keys: Some(0),
        ..Default::default()
    };
    let list = request(input, Method::GET, members.user_on(0), node.bucket().await);
    let output = node
        .service
        .list_object_versions(list)
        .await
        .unwrap()
        .output;
    assert_eq!(output.is_truncated, Some(false));
    assert!(output.versions.unwrap_or_default().is_empty());
    assert!(output.delete_markers.unwrap_or_default().is_empty());
    assert_eq!(output.next_key_marker, None);
    assert_eq!(output.next_version_id_marker, None);
}

// A range no holder answers ends the listing as incomplete instead of a short page.
#[tokio::test]
async fn listing_incomplete_holder() {
    let mut members = members(3, &["h", "p"], 0).await;
    put(&members, 0, "q/1", b"far").await;
    members.nodes[2].stop().await;
    let error = page(&members, 0, list_input(100)).await.unwrap_err();
    assert_eq!(
        *error.code(),
        s3s::S3ErrorCode::Custom("ListingIncomplete".into())
    );
    assert_eq!(
        error.status_code(),
        Some(http::StatusCode::SERVICE_UNAVAILABLE)
    );
    // A prefix inside the ranges still reachable lists without the stopped member.
    let near = s3s::dto::ListObjectsV2Input {
        prefix: Some("a/".to_string()),
        ..list_input(100)
    };
    assert!(page(&members, 0, near).await.is_ok());
}

// Copies here never receive their records, as a lagging copy; every node still lists all keys.
#[tokio::test]
async fn copies_defer_listing() {
    use s3s::dto::ListObjectsInput;
    let members = members(3, &["h", "p"], 1).await;
    for key in SPREAD {
        put(&members, 0, key, key.as_bytes()).await;
    }
    for on in 0..3 {
        let (keys, _, next) = page(&members, on, list_input(100)).await.unwrap();
        assert_eq!((keys, next), (SPREAD.map(String::from).to_vec(), None));
        let node = &members.nodes[on];
        let input = ListObjectsInput {
            bucket: BUCKET.to_string(),
            ..Default::default()
        };
        let list = request(input, Method::GET, members.user_on(on), node.bucket().await);
        let output = node.service.list_objects(list).await.unwrap().output;
        let keys: Vec<String> = (output.contents.unwrap_or_default().into_iter())
            .filter_map(|object| object.key)
            .collect();
        assert_eq!(keys, SPREAD);
    }
}

// A miss on a copy that has not received the key yet goes on to the range's coordinator.
#[tokio::test]
async fn copy_miss_forwards() {
    let members = members(3, &["h", "p"], 1).await;
    for key in SPREAD {
        put(&members, 0, key, key.as_bytes()).await;
    }
    for on in 0..3 {
        let node = &members.nodes[on];
        for key in SPREAD {
            assert_eq!(read(&members, on, key).await.0, key.as_bytes());
            let input = s3s::dto::HeadObjectInput {
                bucket: BUCKET.to_string(),
                key: key.to_string(),
                ..Default::default()
            };
            let head = request(
                input,
                Method::HEAD,
                members.user_on(on),
                node.bucket().await,
            );
            let output = node.service.head_object(head).await.unwrap().output;
            assert_eq!(output.content_length, Some(key.len() as i64));
        }
    }
    assert_eq!(
        *get_error(&members, 0, "q/none").await.code(),
        s3s::S3ErrorCode::NoSuchKey
    );
}

/// Copies the object rows of node `from` to node `to`, as a copy that received them.
async fn copy_rows(members: &Members, from: usize, to: usize) {
    use aruna_core::effects::StorageEffect;
    use aruna_core::events::{Event, StorageEvent};
    use aruna_core::keyspaces::{
        BLOB_HEAD_KEYSPACE, BLOB_LOCATIONS_KEYSPACE, BLOB_VERSIONS_KEYSPACE,
    };
    for key_space in [
        BLOB_HEAD_KEYSPACE,
        BLOB_VERSIONS_KEYSPACE,
        BLOB_LOCATIONS_KEYSPACE,
    ] {
        let mut start = None;
        loop {
            let iter = StorageEffect::Iter {
                key_space,
                prefix: None,
                start: start.take(),
                limit: 1000,
                txn_id: None,
            };
            let storage = &members.nodes[from].context.storage_handle;
            let Event::Storage(StorageEvent::IterResult { values, .. }) =
                storage.send_storage_effect(iter).await
            else {
                panic!("rows of {key_space} read");
            };
            let Some((last, _)) = values.last() else {
                break;
            };
            start = Some(aruna_core::effects::IterStart::After(last.clone()));
            for (key, value) in values {
                let write = StorageEffect::Write {
                    key_space,
                    key,
                    value,
                    txn_id: None,
                };
                let storage = &members.nodes[to].context.storage_handle;
                storage.send_storage_effect(write).await;
            }
        }
    }
}

// A copy that still holds an older version never answers a read of the current one.
#[tokio::test]
async fn stale_copy_skipped() {
    let members = members(3, &["h", "p"], 1).await;
    let old = put(&members, 0, "q/1", b"old").await;
    copy_rows(&members, 2, 0).await;
    put(&members, 0, "q/1", b"newer").await;
    assert_eq!(read(&members, 0, "q/1").await.0, b"newer");
    let node = &members.nodes[0];
    let input = s3s::dto::HeadObjectInput {
        bucket: BUCKET.to_string(),
        key: "q/1".to_string(),
        ..Default::default()
    };
    let head = request(input, Method::HEAD, members.user_on(0), node.bucket().await);
    let output = node.service.head_object(head).await.unwrap().output;
    assert_eq!(output.content_length, Some(5));
    // A pinned version is the same everywhere, so the copy still answers it.
    let input = s3s::dto::HeadObjectInput {
        bucket: BUCKET.to_string(),
        key: "q/1".to_string(),
        version_id: Some(old),
        ..Default::default()
    };
    let head = request(input, Method::HEAD, members.user_on(0), node.bucket().await);
    let output = node.service.head_object(head).await.unwrap().output;
    assert_eq!(output.content_length, Some(3));
}

// A copy of the current version reads its source from the coordinator, never a stale copy.
#[tokio::test]
async fn stale_copy_source() {
    let members = members(3, &["h", "p"], 1).await;
    put(&members, 0, "q/src", b"old").await;
    copy_rows(&members, 2, 0).await;
    put(&members, 0, "q/src", b"newer").await;
    // Node 0 keeps the stale copy; node 1 hands the copy to node 0, which keeps it too.
    copy(&members, 0, ("q/src", "k/dst"), None).await.unwrap();
    copy(&members, 1, ("q/src", "a/dst"), None).await.unwrap();
    assert_eq!(read(&members, 1, "k/dst").await.0, b"newer");
    assert_eq!(read(&members, 0, "a/dst").await.0, b"newer");
    // A copy node 0 writes itself is refused with the source's coordinator named.
    let error = copy(&members, 0, ("q/src", "a/own"), None)
        .await
        .unwrap_err();
    assert_eq!(
        *error.code(),
        s3s::S3ErrorCode::Custom("CopySourceNotHeld".into())
    );
    let coordinator = members.nodes[2].node_id().to_string();
    assert!(
        error
            .message()
            .is_some_and(|text| text.contains(&coordinator))
    );
}

// Versions list across ranges newest first per key, delete markers included, and the
// markers of a short page resume the next one.
#[tokio::test]
async fn versions_merge_ranges() {
    use s3s::dto::{DeleteObjectInput, ListObjectVersionsInput};
    let members = members(3, &["h", "p"], 0).await;
    put(&members, 0, "a/1", b"one").await;
    let first = put(&members, 0, "k/1", b"old").await;
    let second = put(&members, 0, "k/1", b"new").await;
    put(&members, 0, "q/1", b"far").await;
    let node = &members.nodes[0];
    let input = DeleteObjectInput {
        bucket: BUCKET.to_string(),
        key: "q/1".to_string(),
        ..Default::default()
    };
    let delete = request(
        input,
        Method::DELETE,
        members.user_on(0),
        node.bucket().await,
    );
    node.service.delete_object(delete).await.unwrap();

    let list = |input: ListObjectVersionsInput| async {
        let list = request(input, Method::GET, members.user_on(0), node.bucket().await);
        node.service
            .list_object_versions(list)
            .await
            .unwrap()
            .output
    };
    let all = list(ListObjectVersionsInput {
        bucket: BUCKET.to_string(),
        ..Default::default()
    })
    .await;
    let versions: Vec<(String, String)> = (all.versions.unwrap_or_default().into_iter())
        .map(|version| (version.key.unwrap(), version.version_id.unwrap()))
        .collect();
    let keys: Vec<&str> = versions.iter().map(|(key, _)| key.as_str()).collect();
    assert_eq!(keys, ["a/1", "k/1", "k/1", "q/1"]);
    assert_eq!(versions[1].1, second);
    assert_eq!(versions[2].1, first);
    let markers = all.delete_markers.unwrap_or_default();
    assert_eq!(markers.len(), 1);
    assert_eq!(markers[0].key.as_deref(), Some("q/1"));
    assert_eq!(markers[0].is_latest, Some(true));

    let mut seen = 0;
    let (mut key_marker, mut version_marker) = (None, None);
    loop {
        let page = list(ListObjectVersionsInput {
            bucket: BUCKET.to_string(),
            max_keys: Some(1),
            key_marker: key_marker.clone(),
            version_id_marker: version_marker.clone(),
            ..Default::default()
        })
        .await;
        let count = page.versions.unwrap_or_default().len();
        seen += count + page.delete_markers.unwrap_or_default().len();
        if page.is_truncated != Some(true) {
            break;
        }
        (key_marker, version_marker) = (page.next_key_marker, page.next_version_id_marker);
    }
    assert_eq!(seen, 5);
}

// Open uploads list across ranges with the ids clients use, each range from its
// coordinator, and the upload markers page through them one by one.
#[tokio::test]
async fn uploads_merge_ranges() {
    use s3s::dto::ListMultipartUploadsInput;
    let members = members(3, &["h", "p"], 0).await;
    let mut opened = Vec::new();
    for key in ["a/up", "k/up", "q/up"] {
        opened.push((key.to_string(), create_upload(&members, 0, key).await));
    }
    let node = &members.nodes[0];
    let list = |input: ListMultipartUploadsInput| async {
        let list = request(input, Method::GET, members.user_on(0), node.bucket().await);
        node.service
            .list_multipart_uploads(list)
            .await
            .unwrap()
            .output
    };
    let all = list(ListMultipartUploadsInput {
        bucket: BUCKET.to_string(),
        ..Default::default()
    })
    .await;
    let listed: Vec<(String, String)> = (all.uploads.unwrap_or_default().into_iter())
        .map(|upload| (upload.key.unwrap(), upload.upload_id.unwrap()))
        .collect();
    assert_eq!(listed, opened);

    let mut paged = Vec::new();
    let (mut key_marker, mut upload_marker) = (None, None);
    loop {
        let page = list(ListMultipartUploadsInput {
            bucket: BUCKET.to_string(),
            max_uploads: Some(1),
            key_marker: key_marker.clone(),
            upload_id_marker: upload_marker.clone(),
            ..Default::default()
        })
        .await;
        paged.extend(
            page.uploads
                .unwrap_or_default()
                .into_iter()
                .filter_map(|u| u.key),
        );
        if page.is_truncated != Some(true) {
            break;
        }
        (key_marker, upload_marker) = (page.next_key_marker, page.next_upload_id_marker);
    }
    assert_eq!(paged, ["a/up", "k/up", "q/up"]);
}

// An unsigned browser request for a public folder of a distributed bucket lists the folder
// across its key ranges, as the S3 listing does, and every name is checked for Everyone.
#[tokio::test]
async fn folder_spans_ranges() {
    use aruna_core::user::id::UserId;
    let members = members(3, &["f/m", "p"], 0).await;
    for key in ["f/a.txt", "f/z.txt", "g/other"] {
        put(&members, 0, key, b"public").await;
    }
    members.publish().await;
    let node = &members.nodes[0];
    let mut anonymous = members.user_on(0);
    anonymous.user_identity = UserId::nil(members.realm_id);
    let mut get = request(get_input("f/"), Method::GET, anonymous, node.bucket().await);
    get.headers
        .insert(http::header::ACCEPT, "text/html".parse().unwrap());
    let output = node.service.get_object(get).await.unwrap().output;
    let html = String::from_utf8(body_of(output.body).await).unwrap();
    assert!(html.contains("a.txt"), "{html}");
    assert!(html.contains("z.txt"), "{html}");
    assert!(!html.contains("other"), "{html}");
}

// The version 1 listing merges the ranges too and resumes after its marker.
#[tokio::test]
async fn listing_v1_merges() {
    use s3s::dto::ListObjectsInput;
    let members = members(3, &["h", "p"], 0).await;
    for key in SPREAD {
        put(&members, 0, key, key.as_bytes()).await;
    }
    let node = &members.nodes[0];
    let list = |marker: Option<&str>| {
        let input = ListObjectsInput {
            bucket: BUCKET.to_string(),
            marker: marker.map(str::to_string),
            ..Default::default()
        };
        (input, members.user_on(0))
    };
    let (input, user) = list(None);
    let output = (node.service)
        .list_objects(request(input, Method::GET, user, node.bucket().await))
        .await
        .unwrap()
        .output;
    let keys: Vec<String> = (output.contents.unwrap_or_default().into_iter())
        .filter_map(|object| object.key)
        .collect();
    assert_eq!(keys, SPREAD);
    let (input, user) = list(Some("a/2"));
    let output = (node.service)
        .list_objects(request(input, Method::GET, user, node.bucket().await))
        .await
        .unwrap()
        .output;
    let keys: Vec<String> = (output.contents.unwrap_or_default().into_iter())
        .filter_map(|object| object.key)
        .collect();
    assert_eq!(keys, ["k/1", "q/1", "q/2"]);
}

// A relayed copy can replace the source's metadata like any copy.
#[tokio::test]
async fn relay_replaces_metadata() {
    let members = members(3, &["h", "p"], 0).await;
    put(&members, 0, "q/src", b"relayed").await;
    copy(&members, 0, ("q/src", "k/dst"), Some(("lab", "relay")))
        .await
        .unwrap();
    let (_, read) = read(&members, 1, "k/dst").await;
    let metadata = read.metadata.unwrap_or_default();
    assert_eq!(metadata.get("lab").map(String::as_str), Some("relay"));
}

/// Members whose node 2 holds a version of `q/src`, of which node 3 has only the record.
async fn record_member(strategy: DataStrategy) -> (Members, String) {
    let members = members(4, &["h", "p", "t"], 1).await;
    put(&members, 2, "q/first", b"held").await;
    let source = copy(&members, 2, ("q/first", "q/src"), Some(("lab", "spire")))
        .await
        .unwrap();
    let version = source.version_id.unwrap();
    members
        .keep_record((2, 3, strategy), ("q/src", &version), b"held")
        .await;
    (members, version)
}

/// The HEAD of one version of `q/src` as node `on` gets it.
async fn version_head(
    members: &Members,
    on: usize,
    version: &str,
) -> S3Request<s3s::dto::HeadObjectInput> {
    let node = &members.nodes[on];
    let input = s3s::dto::HeadObjectInput {
        bucket: BUCKET.to_string(),
        key: "q/src".to_string(),
        version_id: Some(version.to_string()),
        ..Default::default()
    };
    let user = members.user_on(on);
    let head = request(input, Method::HEAD, user, node.bucket().await);
    at(head, "q/src", &format!("versionId={version}"))
}

async fn head_version(members: &Members, on: usize, version: &str) -> s3s::dto::HeadObjectOutput {
    let head = version_head(members, on, version).await;
    let answer = members.nodes[on].service.head_object(head).await;
    answer.unwrap().output
}

// A member with only the record of a version answers its HEAD as the holder does, and from the
// record alone while the holder's S3 endpoint is away.
#[tokio::test]
async fn record_answers_head() {
    let (mut members, version) = record_member(DataStrategy::Stream).await;
    put(&members, 2, "q/src", b"newer bytes").await;
    let held = head_version(&members, 2, &version).await;
    assert!(held.e_tag.is_some() && held.metadata.is_some());
    let here = head_version(&members, 3, &version).await;
    assert_eq!(here.e_tag, held.e_tag);
    assert_eq!(here.content_length, Some(4));
    assert_eq!(here.metadata, held.metadata);
    assert_eq!(here.version_id, held.version_id);
    assert!(here.last_modified.is_some());

    members.nodes[2].stop().await;
    let alone = head_version(&members, 3, &version).await;
    assert_eq!(alone.content_length, Some(4));
    assert_eq!(alone.version_id, held.version_id);
}

// Another member that asks this one gets a miss, so that it asks the coordinator for the ETag.
#[tokio::test]
async fn record_misses_delegated() {
    let (members, version) = record_member(DataStrategy::Stream).await;
    // The coordinator is asked first, so a read of just this copy gets what the record says.
    for copy_read in [false, true] {
        let mut head = version_head(&members, 3, &version).await;
        head.extensions.insert(DelegatedRequest {
            issuer: members.nodes[0].node_id(),
            nonce: [6; 16],
            payload: Payload::Framed { checksum: None },
            copy_read,
            share: None,
        });
        let answer = members.nodes[3].service.head_object(head).await;
        let missed = answer.map_err(|error| error.code().clone()).err();
        let expected = (!copy_read).then_some(s3s::S3ErrorCode::NoSuchVersion);
        assert_eq!(missed, expected, "copy read {copy_read}");
    }
}

/// Copies one version of `q/src` on node 3 to `key`.
async fn copy_version(
    members: &Members,
    version: &str,
    key: &str,
    (matching, changed): (Option<&ETag>, Option<&ETag>),
) -> Result<s3s::dto::CopyObjectOutput, s3s::S3ErrorCode> {
    let node = &members.nodes[3];
    let input = s3s::dto::CopyObjectInput::builder()
        .bucket(BUCKET.to_string())
        .key(key.to_string())
        .copy_source(source_version(version))
        .copy_source_if_match(matching.cloned().map(ETagCondition::ETag))
        .copy_source_if_none_match(changed.cloned().map(ETagCondition::ETag))
        .build()
        .unwrap();
    let copy = request(input, Method::PUT, members.user_on(3), node.bucket().await);
    let copied = node.service.copy_object(copy).await;
    copied
        .map(|response| response.output)
        .map_err(|error| error.code().clone())
}

fn source_version(version: &str) -> s3s::dto::CopySource {
    s3s::dto::CopySource::Bucket {
        bucket: BUCKET.into(),
        key: "q/src".into(),
        version_id: Some(version.into()),
    }
}

/// The refusal of a part copied from one version of `q/src` on node 3, if any.
async fn part_refusal(
    members: &Members,
    version: &str,
    (matching, changed): (Option<&ETag>, Option<&ETag>),
) -> Option<s3s::S3ErrorCode> {
    let (node, key) = (&members.nodes[3], "t/parts");
    let part = s3s::dto::UploadPartCopyInput::builder()
        .bucket(BUCKET.to_string())
        .key(key.to_string())
        .copy_source(source_version(version))
        .copy_source_if_match(matching.cloned().map(ETagCondition::ETag))
        .copy_source_if_none_match(changed.cloned().map(ETagCondition::ETag))
        .part_number(1)
        .upload_id(create_upload(members, 3, key).await)
        .build()
        .unwrap();
    let part = request(part, Method::PUT, members.user_on(3), node.bucket().await);
    let copied = node.service.upload_part_copy(part).await;
    copied.err().map(|error| error.code().clone())
}

// The same member copies that version to a key it coordinates or another node does, whole or as a
// part, under the conditions a holder checks, also when it keeps the bytes it reads.
#[tokio::test]
async fn record_copies_here() {
    for (strategy, key, home) in [
        (DataStrategy::Stream, "t/dst", 3),
        (DataStrategy::CopyOnUse, "t/dst", 3),
        (DataStrategy::Stream, "a/dst", 0),
    ] {
        let (members, version) = record_member(strategy).await;
        let tag = head_version(&members, 2, &version).await.e_tag.unwrap();
        let other = ETag::Strong("other".into());
        let (mut refusals, mut parts) = (Vec::new(), Vec::new());
        for conditions in [
            (Some(&tag), None),
            (Some(&other), None),
            (None, Some(&tag)),
            (None, Some(&other)),
            (None, None),
        ] {
            let copied = copy_version(&members, &version, key, conditions).await;
            refusals.push(copied.err());
            parts.push(part_refusal(&members, &version, conditions).await);
        }
        let refused = Some(s3s::S3ErrorCode::PreconditionFailed);
        assert_eq!(
            refusals,
            [None, refused.clone(), refused, None, None],
            "{strategy:?} to {key}"
        );
        assert_eq!(parts, refusals, "{strategy:?} as a part");
        let (body, copied) = read(&members, 3, key).await;
        assert_eq!(body, b"held");
        assert_eq!(copied.e_tag, Some(tag));
        assert_eq!(
            origin_of(&members, home, key).await,
            global_copy(&members, &version)
        );
    }
}

// A copy from bytes the member kept on an earlier read gets a file of its own: the kept one is
// deleted when the member drops it.
#[tokio::test]
async fn copy_owns_bytes() {
    use aruna_core::structs::storage::distribution::on_use::kept_copy;
    use aruna_ops_data::s3::object::head::{HeadObjectInput, HeadObjectOperation};
    let (members, version) = record_member(DataStrategy::CopyOnUse).await;
    let node = &members.nodes[3];
    let input = GetObjectInput {
        version_id: Some(version.clone()),
        ..get_input("q/src")
    };
    let get = request(input, Method::GET, members.user_on(3), node.bucket().await);
    let output = node.service.get_object(get).await.unwrap().output;
    assert!(output.e_tag.is_some());
    assert_eq!(body_of(output.body).await, b"held");
    copy_version(&members, &version, "t/dst", (None, None))
        .await
        .unwrap();
    let head = HeadObjectOperation::new(HeadObjectInput {
        bucket: BUCKET.to_string(),
        key: "t/dst".to_string(),
        version_id: None,
    });
    let head = aruna_runner::driver::drive(head, &node.context).await;
    let location = head.unwrap().location.unwrap();
    assert!(!kept_copy(&location), "{}", location.backend_path);
}

// A HEAD of a missing key the member keeps records of is a plain miss.
#[tokio::test]
async fn head_miss_local() {
    let members = members(3, &["h", "p"], 0).await;
    let node = &members.nodes[0];
    let input = s3s::dto::HeadObjectInput {
        bucket: BUCKET.to_string(),
        key: "a/none".to_string(),
        ..Default::default()
    };
    let head = request(input, Method::HEAD, members.user_on(0), node.bucket().await);
    let error = node.service.head_object(head).await.unwrap_err();
    assert_eq!(*error.code(), s3s::S3ErrorCode::NoSuchKey);
}

// An upload listing resumes after the tagged id clients see, and an ordinary bucket's
// uploads list with their stored ids.
#[tokio::test]
async fn upload_markers_tagged() {
    use aruna_ops_data::s3::bucket::create::CreateBucketOperation;
    use s3s::dto::ListMultipartUploadsInput;
    let members = members(3, &["h", "p"], 0).await;
    let first = create_upload(&members, 0, "a/up").await;
    create_upload(&members, 0, "k/up").await;
    let node = &members.nodes[0];
    let input = ListMultipartUploadsInput {
        bucket: BUCKET.to_string(),
        key_marker: Some("a/up".to_string()),
        upload_id_marker: Some(first),
        ..Default::default()
    };
    let list = request(input, Method::GET, members.user_on(0), node.bucket().await);
    let output = node
        .service
        .list_multipart_uploads(list)
        .await
        .unwrap()
        .output;
    let keys: Vec<String> = (output.uploads.unwrap_or_default().into_iter())
        .filter_map(|upload| upload.key)
        .collect();
    assert_eq!(keys, ["k/up"]);

    let mut plain = node.bucket().await;
    plain.distribution = None;
    let create = CreateBucketOperation::new("plain".to_string(), plain.clone());
    aruna_runner::driver::drive(create, &node.context)
        .await
        .unwrap();
    let input = s3s::dto::CreateMultipartUploadInput {
        bucket: "plain".to_string(),
        key: "up".to_string(),
        ..Default::default()
    };
    let create = request(input, Method::POST, members.user_on(0), plain.clone());
    let upload_id = (node.service.create_multipart_upload(create).await.unwrap())
        .output
        .upload_id
        .unwrap();
    let input = ListMultipartUploadsInput {
        bucket: "plain".to_string(),
        ..Default::default()
    };
    let list = request(input, Method::GET, members.user_on(0), plain);
    let output = node
        .service
        .list_multipart_uploads(list)
        .await
        .unwrap()
        .output;
    let ids: Vec<String> = (output.uploads.unwrap_or_default().into_iter())
        .filter_map(|upload| upload.upload_id)
        .collect();
    assert_eq!(ids, [upload_id]);
}

/// A request that reached the handler without the access hook's context.
fn bare<T>(input: T) -> S3Request<T> {
    S3Request {
        input,
        method: Method::GET,
        uri: Uri::from_static("/"),
        headers: HeaderMap::new(),
        extensions: Extensions::new(),
        credentials: None,
        region: None,
        service: None,
        trailing_headers: None,
    }
}

// Upload requests without an authenticated caller are refused before any lookup.
#[tokio::test]
async fn uploads_need_caller() {
    use s3s::dto::{AbortMultipartUploadInput, ListMultipartUploadsInput, ListPartsInput};
    let members = members(1, &[], 0).await;
    let node = &members.nodes[0];
    let missing = s3s::S3ErrorCode::UnexpectedContent;
    let abort = AbortMultipartUploadInput {
        bucket: BUCKET.to_string(),
        key: "a".to_string(),
        upload_id: "u".to_string(),
        ..Default::default()
    };
    let error = node
        .service
        .abort_multipart_upload(bare(abort))
        .await
        .unwrap_err();
    assert_eq!(*error.code(), missing);
    let parts = ListPartsInput {
        bucket: BUCKET.to_string(),
        key: "a".to_string(),
        upload_id: "u".to_string(),
        ..Default::default()
    };
    let error = node.service.list_parts(bare(parts)).await.unwrap_err();
    assert_eq!(*error.code(), missing);
    let uploads = ListMultipartUploadsInput {
        bucket: BUCKET.to_string(),
        ..Default::default()
    };
    let error = node
        .service
        .list_multipart_uploads(bare(uploads))
        .await
        .unwrap_err();
    assert_eq!(*error.code(), missing);
}

// While a range's coordinator is down, its copy answers reads and listings marked stale, and
// a copy's miss says the key may exist; node 1 coordinates range [h, p), node 2 copies it.
#[tokio::test]
async fn copies_answer_stale() {
    let mut members = members(3, &["h", "p"], 1).await;
    put(&members, 0, "k/1", b"k/1").await;
    copy_rows(&members, 1, 2).await;
    members.nodes[1].stop().await;
    let binding = members.nodes[2].bucket().await.distribution.unwrap();
    let snapshot = snapshot_of(&members.nodes[2].service, &binding).await;
    let range_id = snapshot.config.ranges[1].range_id;
    let stale = format!("range={range_id}");
    for on in [0, 2] {
        let node = &members.nodes[on];
        let input = s3s::dto::HeadObjectInput {
            bucket: BUCKET.to_string(),
            key: "k/1".to_string(),
            ..Default::default()
        };
        let head = request(
            input,
            Method::HEAD,
            members.user_on(on),
            node.bucket().await,
        );
        let answer = node.service.head_object(head).await.unwrap();
        assert_eq!(answer.output.content_length, Some(3));
        assert_eq!(answer.headers.get(STALE_HEADER).unwrap(), stale.as_str());
        let input = s3s::dto::GetObjectTaggingInput {
            bucket: BUCKET.to_string(),
            key: "k/1".to_string(),
            ..Default::default()
        };
        let tags = request(input, Method::GET, members.user_on(on), node.bucket().await);
        let answer = node.service.get_object_tagging(at(tags, "k/1", "tagging"));
        let mark = answer.await.unwrap().headers.remove(STALE_HEADER);
        assert_eq!(mark.expect("the tags are marked"), stale.as_str());

        let error = get_error(&members, on, "k/none").await;
        assert_eq!(*error.code(), s3s::S3ErrorCode::NoSuchKey);
        assert!(
            error
                .message()
                .is_some_and(|text| text.contains("may be behind"))
        );
        let headers = error.headers().unwrap();
        assert_eq!(headers.get(STALE_HEADER).unwrap(), stale.as_str());

        let input = s3s::dto::ListObjectsV2Input {
            prefix: Some("k/".to_string()),
            ..list_input(100)
        };
        let list = request(input, Method::GET, members.user_on(on), node.bucket().await);
        let answer = node.service.list_objects_v2(list).await.unwrap();
        let keys: Vec<String> = (answer.output.contents.unwrap_or_default().into_iter())
            .filter_map(|object| object.key)
            .collect();
        assert_eq!(keys, ["k/1"]);
        assert_eq!(answer.headers.get(STALE_HEADER).unwrap(), stale.as_str());
    }
    // A range whose coordinator answers is never marked.
    put(&members, 0, "a/1", b"a/1").await;
    let (keys, _, _) = page(
        &members,
        0,
        s3s::dto::ListObjectsV2Input {
            prefix: Some("a/".to_string()),
            ..list_input(100)
        },
    )
    .await
    .unwrap();
    assert_eq!(keys, ["a/1"]);
}

// A current read delegated to a member that does not coordinate the key's range is refused,
// unless the sender asked it as a copy; node 1 coordinates range [h, p), node 2 copies it.
#[tokio::test]
async fn copy_read_marked() {
    use aruna_core::structs::storage::distribution::delegation::COPY_READ_HEADER;
    let members = members(3, &["h", "p"], 1).await;
    put(&members, 0, "k/1", b"k/1").await;
    copy_rows(&members, 1, 2).await;
    let binding = members.nodes[0].bucket().await.distribution.unwrap();
    let snapshot = snapshot_of(&members.nodes[0].service, &binding).await;
    let copy = aruna_ops_data::s3::object::member::read::MemberTarget {
        set_id: binding.set_id,
        range_id: snapshot.config.ranges[1].range_id,
        node_id: members.nodes[2].node_id(),
    };
    let read = || aruna_ops_data::s3::object::member::read::MemberRequest {
        method: aruna_core::member_read::MemberMethod::Get,
        operation: "GetObject",
        bucket: BUCKET.to_string(),
        key: "k/1".to_string(),
        query: None,
        headers: Vec::new(),
        body: aruna_ops_data::s3::object::member::read::MemberPayload::Empty,
    };
    let service = &members.nodes[0].service;
    let error = service
        .forward_read(&members.user_on(0), &copy, read())
        .await
        .unwrap_err();
    assert_eq!(error.code().as_str(), "WrongCoordinator");
    let mut marked = read();
    (marked.headers).push((COPY_READ_HEADER.to_string(), "1".to_string()));
    let answer = service
        .forward_read(&members.user_on(0), &copy, marked)
        .await;
    let text = service.answer_text(answer.unwrap()).await.unwrap();
    assert_eq!(text, "k/1");
}

/// The errors of a replication rule from and to a bucket whose set has `count` members.
async fn rule_errors(count: u8, boundaries: &[&str]) -> Vec<Option<String>> {
    use aruna_core::structs::storage::replication::ArunaArn;
    use s3s::dto::{
        Destination, PutBucketReplicationInput, ReplicationConfiguration, ReplicationRule,
        ReplicationRuleStatus,
    };
    let members = members(count, boundaries, 0).await;
    let node = &members.nodes[0];
    let bound = node.bucket().await;
    let mut plain = bound.clone();
    plain.distribution = None;
    let create = aruna_ops_data::s3::bucket::create::CreateBucketOperation::new;
    let create = create("plain".to_string(), plain.clone());
    let created = aruna_runner::driver::drive(create, node.service.state.as_ref()).await;
    created.unwrap();
    let mut codes = Vec::new();
    for (source, target, info) in [(BUCKET, "plain", bound), ("plain", BUCKET, plain)] {
        let target = ArunaArn::s3_bucket(members.realm_id, node.node_id(), target).unwrap();
        let rule = ReplicationRule {
            delete_marker_replication: None,
            destination: Destination {
                access_control_translation: None,
                account: None,
                bucket: target.to_string(),
                encryption_configuration: None,
                metrics: None,
                replication_time: None,
                storage_class: None,
            },
            existing_object_replication: None,
            filter: None,
            id: None,
            prefix: None,
            priority: None,
            source_selection_criteria: None,
            status: ReplicationRuleStatus::from_static(ReplicationRuleStatus::ENABLED),
        };
        let input = PutBucketReplicationInput {
            bucket: source.to_string(),
            replication_configuration: ReplicationConfiguration {
                role: "arn:aruna:replication-role".to_string(),
                rules: vec![rule],
            },
            checksum_algorithm: None,
            content_md5: None,
            expected_bucket_owner: None,
            token: None,
        };
        let put = request(input, Method::PUT, members.user_on(0), info);
        let answer = node.service.put_bucket_replication(put).await;
        codes.push(answer.err().map(|error| error.code().as_str().to_string()));
    }
    codes
}

// A bucket stored on several nodes is neither the source nor the target of a replication rule.
// The only member of a set has every file, so its bucket is a source.
#[tokio::test]
async fn replication_refused() {
    let refused = Some("InvalidRequest".to_string());
    let several = rule_errors(2, &["h"]).await;
    assert_eq!(several, [refused.clone(), refused.clone()]);
    assert_eq!(rule_errors(1, &[]).await, [None, refused]);
}

/// Seeds the ordinary bucket `name` of the members' group on node `on`.
async fn plain_bucket(members: &Members, on: usize, name: &str) {
    let (context, owner) = (&members.nodes[on].context, members.user.user_identity);
    aruna_runner::testing::seed_bucket(context, name, members.group_id, owner, vec![]).await;
}

/// A request of the members' user on the ordinary bucket `name` of node `on`.
async fn plain_request<T>(
    members: &Members,
    (on, name): (usize, &str),
    method: Method,
    input: T,
) -> S3Request<T> {
    let info = aruna_core::bucket_read::GetBucketOperation::new(name.to_string());
    let info = aruna_runner::driver::drive(info, &members.nodes[on].context).await;
    request(input, method, members.user_on(on), info.unwrap())
}

/// Puts `body` as `src` into the ordinary bucket `name` of node `on`.
async fn plain_put(members: &Members, (on, name): (usize, &str), body: &[u8]) -> String {
    let input = PutObjectInput {
        bucket: name.to_string(),
        key: "src".to_string(),
        content_length: Some(body.len() as i64),
        body: Some(StreamingBlob::from(bytes::Bytes::copy_from_slice(body))),
        ..Default::default()
    };
    let put = plain_request(members, (on, name), Method::PUT, input).await;
    let output = members.nodes[on].service.put_object(put).await.unwrap();
    output.output.version_id.expect("a version id")
}

/// Links `at` in the ordinary bucket `work` of node `on` to `source`; returns its ETag.
async fn link(members: &Members, on: usize, at: &str, source: Source<'_>) -> ETag {
    let copy = s3s::dto::CopyObjectInput::builder()
        .bucket("work".to_string())
        .key(at.to_string())
        .copy_source(copy_source(source))
        .build()
        .unwrap();
    let mut copy = plain_request(members, (on, "work"), Method::PUT, copy).await;
    copy.headers
        .insert("x-aruna-copy-mode", "link".parse().unwrap());
    members.nodes[on].service.copy_object(copy).await.unwrap();
    let head = s3s::dto::HeadObjectInput {
        bucket: "work".to_string(),
        key: at.to_string(),
        ..Default::default()
    };
    let head = plain_request(members, (on, "work"), Method::HEAD, head).await;
    let output = members.nodes[on].service.head_object(head).await.unwrap();
    output.output.e_tag.expect("the ETag of the link")
}

/// Reads the link `at` in `work` through node `on`.
async fn follow(members: &Members, on: usize, at: &str) -> s3s::S3Result<Vec<u8>> {
    let input = GetObjectInput {
        bucket: "work".to_string(),
        key: at.to_string(),
        ..Default::default()
    };
    let get = plain_request(members, (on, "work"), Method::GET, input).await;
    let output = members.nodes[on].service.get_object(get).await?;
    Ok(body_of(output.output.body).await)
}

// A link answers with the bytes of its target, and as missing once that was deleted for good.
#[tokio::test]
async fn link_answers_target() {
    let members = members(2, &["h"], 0).await;
    plain_bucket(&members, 0, "work").await;
    plain_bucket(&members, 0, "plain").await;
    let version = plain_put(&members, (0, "plain"), b"doomed").await;
    link(&members, 0, "gone", ("plain", "src", None)).await;
    assert_eq!(follow(&members, 0, "gone").await.unwrap(), b"doomed");
    let input = s3s::dto::DeleteObjectInput {
        bucket: "plain".to_string(),
        key: "src".to_string(),
        version_id: Some(version),
        ..Default::default()
    };
    let delete = plain_request(&members, (0, "plain"), Method::DELETE, input).await;
    let node = &members.nodes[0];
    node.service.delete_object(delete).await.unwrap();
    let gone = follow(&members, 0, "gone").await.unwrap_err();
    assert_eq!(*gone.code(), s3s::S3ErrorCode::NoSuchKey);
}

// A range that ends behind the source is refused on each copy path, not stored as a shorter part.
#[tokio::test]
async fn cut_part_refused() {
    let members = members(3, &["h", "p"], 0).await;
    let key = "k/copied";
    let upload_id = create_upload(&members, 0, key).await;
    let node = &members.nodes[0];
    for source in ["a/src", "q/src", "k/src"] {
        put(&members, 0, source, b"short").await;
        let input = s3s::dto::UploadPartCopyInput::builder()
            .bucket(BUCKET.to_string())
            .key(key.to_string())
            .copy_source(copy_source((BUCKET, source, None)))
            .copy_source_range(Some("bytes=1-9".to_string()))
            .part_number(1)
            .upload_id(upload_id.clone())
            .build()
            .unwrap();
        let query = format!("partNumber=1&{}", upload_query(&upload_id));
        let copy = request(input, Method::PUT, members.user_on(0), node.bucket().await);
        let mut copy = at(copy, key, &query);
        for (name, value) in [
            ("x-amz-copy-source", format!("{BUCKET}/{source}")),
            ("x-amz-copy-source-range", "bytes=1-9".to_string()),
        ] {
            copy.headers.insert(name, value.parse().unwrap());
        }
        let refused = node.service.upload_part_copy(copy).await.map(drop);
        let refused = refused.expect_err(source);
        assert_eq!(*refused.code(), s3s::S3ErrorCode::InvalidRange, "{source}");
    }
    assert!(listed(&members, 0, key, &upload_id).await.is_empty());
}

/// Copies bytes 2 to 5 of `source` through node 0 into a new upload of `key`, if its ETag is
/// `tag`, and completes the upload.
async fn copy_range(
    members: &Members,
    key: &str,
    source: Source<'_>,
    tag: Option<ETag>,
) -> s3s::S3Result<()> {
    use s3s::dto::{CompleteMultipartUploadInput, CompletedMultipartUpload, CompletedPart};
    let (node, user) = (&members.nodes[0], members.user_on(0));
    let upload_id = create_upload(members, 0, key).await;
    let mut part = s3s::dto::UploadPartCopyInput::builder()
        .bucket(BUCKET.to_string())
        .key(key.to_string())
        .copy_source(copy_source(source))
        .copy_source_range(Some("bytes=2-5".to_string()))
        .part_number(1)
        .upload_id(upload_id.clone())
        .build()
        .unwrap();
    part.copy_source_if_match = tag.map(ETagCondition::ETag);
    let query = format!("partNumber=1&{}", upload_query(&upload_id));
    let part = request(part, Method::PUT, user.clone(), node.bucket().await);
    let part = node.service.upload_part_copy(at(part, key, &query)).await?;
    let e_tag = part.output.copy_part_result.unwrap().e_tag;
    let input = CompleteMultipartUploadInput {
        bucket: BUCKET.to_string(),
        key: key.to_string(),
        upload_id: upload_id.clone(),
        multipart_upload: Some(CompletedMultipartUpload {
            parts: Some(vec![CompletedPart {
                part_number: Some(1),
                e_tag,
                ..Default::default()
            }]),
        }),
        ..Default::default()
    };
    let complete = request(input, Method::POST, user, node.bucket().await);
    let complete = at(complete, key, &upload_query(&upload_id));
    node.service.complete_multipart_upload(complete).await?;
    Ok(())
}

// A copy in parts reads a link at its target, whether this member or another one writes the
// part, and only for a caller who may read the target.
#[tokio::test]
async fn copies_linked_parts() {
    let members = members(2, &["h"], 0).await;
    for bucket in ["work", "plain", "sealed"] {
        plain_bucket(&members, 0, bucket).await;
    }
    seal_bucket(&members, 0, "sealed").await;
    plain_put(&members, (0, "plain"), b"0123456789").await;
    plain_put(&members, (0, "sealed"), b"0123456789").await;
    let tag = link(&members, 0, "open", ("plain", "src", None)).await;
    link(&members, 0, "sealed", ("sealed", "src", None)).await;
    hidden_link(&members, 0, "b/hidden").await;
    for key in ["a/parts", "k/parts"] {
        let open = ("work", "open", None);
        let copied = copy_range(&members, key, open, Some(tag.clone())).await;
        copied.unwrap();
        assert_eq!(read(&members, 0, key).await.0, b"2345", "{key}");
        let other = ETag::Strong("other".to_string());
        let changed = copy_range(&members, key, open, Some(other)).await;
        let changed = changed.unwrap_err();
        assert_eq!(*changed.code(), s3s::S3ErrorCode::PreconditionFailed);
        let hidden = copy_range(&members, key, (BUCKET, "b/hidden", None), None).await;
        let hidden = hidden.unwrap_err();
        assert_eq!(*hidden.code(), s3s::S3ErrorCode::AccessDenied, "{key}");
        let sealed = copy_range(&members, key, ("work", "sealed", None), None).await;
        assert!(downgrade_refused(sealed), "{key}");
    }
}

/// Links `src` of the new ordinary bucket `outside` on node 0 to a file of a web server that
/// names its date but no ETag; the answered switch takes the file away.
async fn outside_file(members: &Members) -> std::sync::Arc<std::sync::atomic::AtomicBool> {
    use aruna_core::structs::execution::source_connector::SourceConnectorKind;
    use aruna_ops_data::connectors::create_connector::{
        SourceConnectorInput, SourceConnectorOperation,
    };
    use aruna_ops_data::s3::object::reference::{
        MaterializeReferenceInput, MaterializeReferenceOperation,
    };
    use aruna_runner::driver::drive;
    use axum::response::IntoResponse;
    use std::sync::atomic::{AtomicBool, Ordering};
    let gone = std::sync::Arc::new(AtomicBool::new(false));
    let taken = gone.clone();
    let answer = move |headers: HeaderMap| {
        let date = ("last-modified", "Thu, 01 Jan 2026 00:00:00 GMT");
        let answer = match (taken.load(Ordering::SeqCst), headers.get("range")) {
            (true, _) => http::StatusCode::NOT_FOUND.into_response(),
            (false, None) => ([date], "0123456789").into_response(),
            (false, Some(_)) => {
                let range = ("content-range", "bytes 2-5/10");
                let status = http::StatusCode::PARTIAL_CONTENT;
                (status, [date, range], "2345").into_response()
            }
        };
        async move { answer }
    };
    let app = axum::Router::new().route("/file.txt", axum::routing::get(answer));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(listener, app).await });
    let node = &members.nodes[0];
    let input = SourceConnectorInput {
        group_id: members.group_id,
        created_by: members.user.user_identity,
        name: "web".to_string(),
        kind: SourceConnectorKind::Http,
        public_config: std::collections::HashMap::from([("endpoint".to_string(), endpoint)]),
        secret_config: Default::default(),
    };
    let connector = drive(SourceConnectorOperation::new(input), &node.context).await;
    plain_bucket(members, 0, "outside").await;
    let bucket = aruna_core::bucket_read::GetBucketOperation::new("outside".to_string());
    let input = MaterializeReferenceInput {
        job_id: None,
        group_id: members.group_id,
        user_id: members.user.user_identity,
        realm_id: members.realm_id,
        node_id: node.node_id(),
        connector_id: connector.unwrap().connector.connector_id,
        source_path: "file.txt".to_string(),
        bucket: "outside".to_string(),
        key: "src".to_string(),
        expected_bucket: drive(bucket, &node.context).await.unwrap(),
        inherited_policies: Vec::new(),
        restrictions: None,
        mirrors: Vec::new(),
    };
    let (now, fresh) = (std::time::SystemTime::now(), ulid::Ulid::generate());
    let write = MaterializeReferenceOperation::new(input, now, fresh);
    drive(write, &node.context).await.unwrap();
    gone
}

// Nothing proves that a file of a web server stays the same between two parts, so a copy that
// asks for one ETag is refused, as a GET of the link is. Without the condition it is copied.
#[tokio::test]
async fn unproven_parts_refused() {
    let members = members(2, &["h"], 0).await;
    plain_bucket(&members, 0, "work").await;
    outside_file(&members).await;
    let tag = link(&members, 0, "web", ("outside", "src", None)).await;
    for key in ["a/parts", "k/parts"] {
        let web = ("work", "web", None);
        copy_range(&members, key, web, None).await.unwrap();
        assert_eq!(read(&members, 0, key).await.0, b"2345", "{key}");
        let refused = copy_range(&members, key, web, Some(tag.clone())).await;
        let refused = refused.unwrap_err();
        assert_eq!(*refused.code(), s3s::S3ErrorCode::PreconditionFailed);
    }
}

// A link to a file that a web server no longer has answers as missing, like the file itself.
#[tokio::test]
async fn lost_source_missing() {
    let members = members(2, &["h"], 0).await;
    plain_bucket(&members, 0, "work").await;
    let gone = outside_file(&members).await;
    link(&members, 0, "web", ("outside", "src", None)).await;
    assert_eq!(follow(&members, 0, "web").await.unwrap(), b"0123456789");
    gone.store(true, std::sync::atomic::Ordering::SeqCst);
    let lost = follow(&members, 0, "web").await.unwrap_err();
    assert_eq!(*lost.code(), s3s::S3ErrorCode::NoSuchKey);
}

// A link copied to another member's key keeps what a GET of the link shows: its own fields and
// the recorded content type, never a field of the target that the link left out.
#[tokio::test]
async fn copy_shows_link() {
    let members = members(2, &["h"], 0).await;
    plain_bucket(&members, 0, "work").await;
    plain_bucket(&members, 0, "plain").await;
    let node = &members.nodes[0];
    let input = PutObjectInput {
        bucket: "plain".to_string(),
        key: "src".to_string(),
        content_length: Some(4),
        content_type: Some("text/csv".to_string()),
        metadata: Some([("internal".to_string(), "yes".to_string())].into()),
        body: Some(StreamingBlob::from(bytes::Bytes::from_static(b"1,2\n"))),
        ..Default::default()
    };
    let put = plain_request(&members, (0, "plain"), Method::PUT, input).await;
    node.service.put_object(put).await.unwrap();
    link(&members, 0, "table", ("plain", "src", None)).await;
    let copy = s3s::dto::CopyObjectInput::builder()
        .bucket(BUCKET.to_string())
        .key("k/table".to_string())
        .copy_source(copy_source(("work", "table", None)))
        .build()
        .unwrap();
    let copy = request(copy, Method::PUT, members.user_on(0), node.bucket().await);
    node.service.copy_object(copy).await.unwrap();
    let (body, copied) = read(&members, 0, "k/table").await;
    assert_eq!(body, b"1,2\n");
    assert_eq!(copied.content_type.as_deref(), Some("text/csv"));
    assert_eq!(copied.metadata.unwrap_or_default(), Default::default());
}
