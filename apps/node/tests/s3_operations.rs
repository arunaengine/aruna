//! Tests S3 bucket and object routes: versioning, deletes, version listing, multipart and part
//! reads.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use crate::shared;

use aruna_api::routes::access::credentials::CreatePathRestriction;
use aruna_core::structs::identity::auth::Permission;
use aruna_core::structs::storage::blob::group_permission_path;
use aws_sdk_s3::Client as S3Client;
use aws_sdk_s3::config::{BehaviorVersion, Credentials, Region};
use aws_sdk_s3::error::ProvideErrorMetadata;
use aws_sdk_s3::presigning::{PresignedRequest, PresigningConfig};
use aws_sdk_s3::primitives::{ByteStream, DateTime};
use aws_sdk_s3::types::{
    BucketVersioningStatus, CompletedMultipartUpload, CompletedPart, Delete, ObjectIdentifier,
    VersioningConfiguration,
};
use shared::{
    AWS_REGION, SeedNode, TestResult, create_bearer_token, create_group_http,
    create_restricted_credentials, create_s3_credentials, run_step, s3_client, s3_group,
    sign_token, spawn_complete_seed,
};
use std::time::Duration;
use ulid::Ulid;

fn service_error_code<T, E>(result: &Result<T, aws_sdk_s3::error::SdkError<E>>) -> Option<String>
where
    E: ProvideErrorMetadata,
{
    result
        .as_ref()
        .err()
        .and_then(|err| err.as_service_error().and_then(|inner| inner.code()))
        .map(ToOwned::to_owned)
}

/// Sends one presigned request unchanged, so a step sees the HTTP status the SDK hides.
async fn send_presigned(request: PresignedRequest) -> TestResult<reqwest::Response> {
    let method = reqwest::Method::from_bytes(request.method().as_bytes())?;
    let mut builder = reqwest::Client::new().request(method, request.uri());
    for (name, value) in request.headers() {
        builder = builder.header(name, value);
    }
    Ok(builder.send().await?)
}

fn header_text(response: &reqwest::Response, name: &str) -> Option<String> {
    let value = response.headers().get(name)?;
    value.to_str().ok().map(str::to_string)
}

/// Runs the bucket steps on one complete seed; each step owns its group and bucket.
#[tokio::test]
async fn bucket_lifecycle_scenario() -> TestResult<()> {
    let seed = spawn_complete_seed().await?;
    let result = async {
        run_step("head_bucket_state", head_bucket_state(&seed)).await?;
        run_step(
            "versioning_rejects_suspend",
            versioning_rejects_suspend(&seed),
        )
        .await?;
        Ok(())
    }
    .await;
    seed.shutdown().await;
    result
}

/// Runs the object delete steps on one complete seed; each step owns its group and bucket.
#[tokio::test]
async fn object_delete_scenario() -> TestResult<()> {
    let seed = spawn_complete_seed().await?;
    let result = async {
        run_step("delete_marks_keys", delete_marks_keys(&seed)).await?;
        run_step("quiet_delete_omits", quiet_delete_omits(&seed)).await?;
        run_step(
            "delete_authorizes_entries",
            delete_authorizes_entries(&seed),
        )
        .await?;
        run_step("delete_bad_version", delete_bad_version(&seed)).await?;
        Ok(())
    }
    .await;
    seed.shutdown().await;
    result
}

/// Runs the version listing steps on one complete seed; each step owns its group and bucket.
#[tokio::test]
async fn version_listing_scenario() -> TestResult<()> {
    let seed = spawn_complete_seed().await?;
    let result = async {
        run_step("versions_order_markers", versions_order_markers(&seed)).await?;
        run_step("versions_honor_prefix", versions_honor_prefix(&seed)).await?;
        run_step("versions_paginate_keys", versions_paginate_keys(&seed)).await?;
        Ok(())
    }
    .await;
    seed.shutdown().await;
    result
}

/// Runs the multipart and conditional read steps on one complete seed; each step owns its group
/// and bucket.
#[tokio::test]
async fn multipart_upload_scenario() -> TestResult<()> {
    let seed = spawn_complete_seed().await?;
    let result = async {
        run_step("refresh_keeps_presigned", refresh_keeps_presigned(&seed)).await?;
        run_step(
            "multipart_listing_updates",
            multipart_listing_updates(&seed),
        )
        .await?;
        run_step("conditional_reads", conditional_reads(&seed)).await?;
        Ok(())
    }
    .await;
    seed.shutdown().await;
    result
}

async fn head_bucket_state(seed: &SeedNode) -> TestResult<()> {
    let client = s3_group(seed, "s3-ops-head-bucket").await?;

    async {
        let bucket = "s3-ops-head-bucket";
        client.create_bucket().bucket(bucket).send().await?;

        client.head_bucket().bucket(bucket).send().await?;

        let missing = client
            .head_bucket()
            .bucket("s3-ops-head-bucket-missing")
            .send()
            .await;
        let error = missing
            .expect_err("head_bucket on missing bucket must fail")
            .into_service_error();
        assert!(error.is_not_found(), "expected NotFound, got {error:?}");
        Ok(())
    }
    .await
}

async fn versioning_rejects_suspend(seed: &SeedNode) -> TestResult<()> {
    let client = s3_group(seed, "s3-ops-versioning").await?;

    async {
        let bucket = "s3-ops-versioning";
        client.create_bucket().bucket(bucket).send().await?;

        let versioning = client.get_bucket_versioning().bucket(bucket).send().await?;
        assert_eq!(versioning.status(), Some(&BucketVersioningStatus::Enabled));

        client
            .put_bucket_versioning()
            .bucket(bucket)
            .versioning_configuration(
                VersioningConfiguration::builder()
                    .status(BucketVersioningStatus::Enabled)
                    .build(),
            )
            .send()
            .await?;

        let suspended = client
            .put_bucket_versioning()
            .bucket(bucket)
            .versioning_configuration(
                VersioningConfiguration::builder()
                    .status(BucketVersioningStatus::Suspended)
                    .build(),
            )
            .send()
            .await;
        assert_eq!(
            service_error_code(&suspended).as_deref(),
            Some("NotImplemented")
        );
        Ok(())
    }
    .await
}

async fn delete_marks_keys(seed: &SeedNode) -> TestResult<()> {
    let client = s3_group(seed, "s3-ops-delete-batch").await?;

    async {
        let bucket = "s3-ops-delete-batch";
        client.create_bucket().bucket(bucket).send().await?;

        for key in ["keep/a.txt", "keep/b.txt"] {
            client
                .put_object()
                .bucket(bucket)
                .key(key)
                .body(ByteStream::from_static(b"delete batch body"))
                .send()
                .await?;
        }

        let delete = Delete::builder()
            .objects(ObjectIdentifier::builder().key("keep/a.txt").build()?)
            .objects(ObjectIdentifier::builder().key("keep/b.txt").build()?)
            .objects(
                ObjectIdentifier::builder()
                    .key("keep/missing.txt")
                    .build()?,
            )
            .quiet(false)
            .build()?;
        let output = client
            .delete_objects()
            .bucket(bucket)
            .delete(delete)
            .send()
            .await?;

        assert!(output.errors().is_empty(), "unexpected errors: {output:?}");
        assert_eq!(output.deleted().len(), 3);
        for deleted in output.deleted() {
            assert_eq!(deleted.delete_marker(), Some(true));
            assert!(deleted.delete_marker_version_id().is_some());
        }

        // A delete marker now shadows the previously existing key.
        let head = client
            .head_object()
            .bucket(bucket)
            .key("keep/a.txt")
            .send()
            .await;
        assert!(head.is_err());
        Ok(())
    }
    .await
}

async fn quiet_delete_omits(seed: &SeedNode) -> TestResult<()> {
    let client = s3_group(seed, "s3-ops-delete-quiet").await?;

    async {
        let bucket = "s3-ops-delete-quiet";
        client.create_bucket().bucket(bucket).send().await?;
        client
            .put_object()
            .bucket(bucket)
            .key("quiet.txt")
            .body(ByteStream::from_static(b"quiet body"))
            .send()
            .await?;

        let delete = Delete::builder()
            .objects(ObjectIdentifier::builder().key("quiet.txt").build()?)
            .quiet(true)
            .build()?;
        let output = client
            .delete_objects()
            .bucket(bucket)
            .delete(delete)
            .send()
            .await?;

        assert!(output.deleted().is_empty(), "quiet mode must omit deleted");
        assert!(output.errors().is_empty());
        Ok(())
    }
    .await
}

async fn delete_authorizes_entries(seed: &SeedNode) -> TestResult<()> {
    let admin_token = create_bearer_token(
        seed.context.as_ref(),
        seed.user_id,
        seed.realm_id,
        seed.capabilities.clone(),
    )
    .await?;
    let group = create_group_http(&seed.base_url, &admin_token, "s3-ops-delete-scoped").await?;
    let full_credentials =
        create_s3_credentials(&seed.base_url, &admin_token, &group.group_id).await?;
    let endpoint = seed
        .s3
        .as_ref()
        .ok_or_else(|| std::io::Error::other("seed node did not start S3 server"))?;
    let full_client = s3_client(endpoint, &full_credentials);

    async {
        let bucket = "s3-ops-delete-scoped";
        full_client.create_bucket().bucket(bucket).send().await?;
        for key in ["scoped/in.txt", "other/out.txt"] {
            full_client
                .put_object()
                .bucket(bucket)
                .key(key)
                .body(ByteStream::from_static(b"scoped delete body"))
                .send()
                .await?;
        }

        // Mint a credential scoped to the "scoped/" prefix only.
        let group_root =
            group_permission_path(seed.realm_id, group.group_id.parse()?, seed.net.node_id());
        let scoped_credentials = create_restricted_credentials(
            &seed.base_url,
            &admin_token,
            &group.group_id,
            Some(vec![CreatePathRestriction {
                pattern: format!("{group_root}/{bucket}/scoped/**"),
                permission: Permission::WRITE.to_string(),
            }]),
        )
        .await?;
        let scoped_client = s3_client(endpoint, &scoped_credentials);

        let delete = Delete::builder()
            .objects(ObjectIdentifier::builder().key("scoped/in.txt").build()?)
            .objects(ObjectIdentifier::builder().key("other/out.txt").build()?)
            .quiet(false)
            .build()?;
        let output = scoped_client
            .delete_objects()
            .bucket(bucket)
            .delete(delete)
            .send()
            .await?;

        // In-scope key deleted; out-of-scope key rejected per entry, not whole request.
        let deleted_keys: Vec<&str> = output.deleted().iter().filter_map(|d| d.key()).collect();
        assert_eq!(deleted_keys, vec!["scoped/in.txt"]);

        assert_eq!(output.errors().len(), 1);
        let error = &output.errors()[0];
        assert_eq!(error.key(), Some("other/out.txt"));
        assert_eq!(error.code(), Some("AccessDenied"));

        // The out-of-scope object survives; the in-scope object is now shadowed.
        full_client
            .head_object()
            .bucket(bucket)
            .key("other/out.txt")
            .send()
            .await?;
        assert!(
            full_client
                .head_object()
                .bucket(bucket)
                .key("scoped/in.txt")
                .send()
                .await
                .is_err()
        );
        Ok(())
    }
    .await
}

async fn delete_bad_version(seed: &SeedNode) -> TestResult<()> {
    let client = s3_group(seed, "s3-ops-delete-badversion").await?;

    async {
        let bucket = "s3-ops-delete-badversion";
        client.create_bucket().bucket(bucket).send().await?;
        client
            .put_object()
            .bucket(bucket)
            .key("good.txt")
            .body(ByteStream::from_static(b"good body"))
            .send()
            .await?;

        let delete = Delete::builder()
            .objects(ObjectIdentifier::builder().key("good.txt").build()?)
            .objects(
                ObjectIdentifier::builder()
                    .key("bad.txt")
                    .version_id("not-a-ulid")
                    .build()?,
            )
            .quiet(false)
            .build()?;
        let output = client
            .delete_objects()
            .bucket(bucket)
            .delete(delete)
            .send()
            .await?;

        assert_eq!(output.deleted().len(), 1);
        assert_eq!(output.deleted()[0].key(), Some("good.txt"));

        assert_eq!(output.errors().len(), 1);
        let error = &output.errors()[0];
        assert_eq!(error.key(), Some("bad.txt"));
        assert_eq!(error.code(), Some("NoSuchVersion"));
        Ok(())
    }
    .await
}

async fn versions_order_markers(seed: &SeedNode) -> TestResult<()> {
    let client = s3_group(seed, "s3-ops-versions-order").await?;

    async {
        let bucket = "s3-ops-versions-order";
        let key = "versioned.txt";
        let first_body = b"first version body".to_vec();
        let second_body = b"second version body which is longer".to_vec();
        client.create_bucket().bucket(bucket).send().await?;

        let first_put = client
            .put_object()
            .bucket(bucket)
            .key(key)
            .body(ByteStream::from(first_body.clone()))
            .send()
            .await?;
        let first_version = Ulid::from_string(
            first_put
                .version_id()
                .ok_or_else(|| std::io::Error::other("first put missing version id"))?,
        )?;

        let second_put = client
            .put_object()
            .bucket(bucket)
            .key(key)
            .body(ByteStream::from(second_body.clone()))
            .send()
            .await?;
        let second_version = Ulid::from_string(
            second_put
                .version_id()
                .ok_or_else(|| std::io::Error::other("second put missing version id"))?,
        )?;

        let delete = client
            .delete_object()
            .bucket(bucket)
            .key(key)
            .send()
            .await?;
        assert_eq!(delete.delete_marker(), Some(true));
        let marker_version = Ulid::from_string(
            delete
                .version_id()
                .ok_or_else(|| std::io::Error::other("delete missing marker version id"))?,
        )?;

        let listing = client.list_object_versions().bucket(bucket).send().await?;

        assert_eq!(listing.versions().len(), 2);
        assert_eq!(listing.delete_markers().len(), 1);

        // Versions are returned newest-first, neither is the current version.
        let newest = &listing.versions()[0];
        let oldest = &listing.versions()[1];
        assert_eq!(
            Ulid::from_string(newest.version_id().unwrap())?,
            second_version
        );
        assert_eq!(
            Ulid::from_string(oldest.version_id().unwrap())?,
            first_version
        );
        assert_eq!(newest.is_latest(), Some(false));
        assert_eq!(oldest.is_latest(), Some(false));
        assert_eq!(newest.size(), Some(second_body.len() as i64));
        assert_eq!(oldest.size(), Some(first_body.len() as i64));

        // The delete marker is the newest entry overall and is current.
        let marker = &listing.delete_markers()[0];
        assert_eq!(
            Ulid::from_string(marker.version_id().unwrap())?,
            marker_version
        );
        assert_eq!(marker.is_latest(), Some(true));
        assert!(marker_version > second_version);
        Ok(())
    }
    .await
}

async fn versions_honor_prefix(seed: &SeedNode) -> TestResult<()> {
    let client = s3_group(seed, "s3-ops-versions-prefix").await?;

    async {
        let bucket = "s3-ops-versions-prefix";
        client.create_bucket().bucket(bucket).send().await?;
        for key in ["a/1.txt", "a/2.txt", "b/1.txt"] {
            client
                .put_object()
                .bucket(bucket)
                .key(key)
                .body(ByteStream::from_static(b"prefix body"))
                .send()
                .await?;
        }

        let grouped = client
            .list_object_versions()
            .bucket(bucket)
            .delimiter("/")
            .send()
            .await?;
        let mut prefixes: Vec<&str> = grouped
            .common_prefixes()
            .iter()
            .filter_map(|prefix| prefix.prefix())
            .collect();
        prefixes.sort();
        assert_eq!(prefixes, vec!["a/", "b/"]);
        assert!(grouped.versions().is_empty());

        let scoped = client
            .list_object_versions()
            .bucket(bucket)
            .prefix("a/")
            .delimiter("/")
            .send()
            .await?;
        assert!(scoped.common_prefixes().is_empty());
        let mut keys: Vec<&str> = scoped
            .versions()
            .iter()
            .filter_map(|version| version.key())
            .collect();
        keys.sort();
        assert_eq!(keys, vec!["a/1.txt", "a/2.txt"]);
        Ok(())
    }
    .await
}

async fn versions_paginate_keys(seed: &SeedNode) -> TestResult<()> {
    let client = s3_group(seed, "s3-ops-versions-page").await?;

    async {
        let bucket = "s3-ops-versions-page";
        client.create_bucket().bucket(bucket).send().await?;
        for key in ["obj-1", "obj-2", "obj-3"] {
            client
                .put_object()
                .bucket(bucket)
                .key(key)
                .body(ByteStream::from_static(b"page body"))
                .send()
                .await?;
        }

        let page_one = client
            .list_object_versions()
            .bucket(bucket)
            .max_keys(2)
            .send()
            .await?;
        assert_eq!(page_one.is_truncated(), Some(true));
        let page_one_keys: Vec<&str> = page_one
            .versions()
            .iter()
            .filter_map(|version| version.key())
            .collect();
        assert_eq!(page_one_keys, vec!["obj-1", "obj-2"]);

        let next_key = page_one.next_key_marker().map(ToOwned::to_owned);
        let next_version = page_one.next_version_id_marker().map(ToOwned::to_owned);
        assert!(next_key.is_some());

        let mut request = client.list_object_versions().bucket(bucket).max_keys(2);
        if let Some(key_marker) = next_key {
            request = request.key_marker(key_marker);
        }
        if let Some(version_marker) = next_version {
            request = request.version_id_marker(version_marker);
        }
        let page_two = request.send().await?;
        assert_eq!(page_two.is_truncated(), Some(false));
        let page_two_keys: Vec<&str> = page_two
            .versions()
            .iter()
            .filter_map(|version| version.key())
            .collect();
        assert_eq!(page_two_keys, vec!["obj-3"]);
        Ok(())
    }
    .await
}

async fn refresh_keeps_presigned(seed: &SeedNode) -> TestResult<()> {
    // A part signed before its session is refreshed must still upload after the refresh.
    async {
        let bucket = "s3-ops-refresh-presigned";
        let admin_token = create_bearer_token(
            seed.context.as_ref(),
            seed.user_id,
            seed.realm_id,
            seed.capabilities.clone(),
        )
        .await?;
        let group = create_group_http(&seed.base_url, &admin_token, bucket).await?;
        let credentials =
            create_s3_credentials(&seed.base_url, &admin_token, &group.group_id).await?;
        let endpoint = seed
            .s3
            .as_ref()
            .ok_or_else(|| std::io::Error::other("seed node did not start S3 server"))?;
        s3_client(endpoint, &credentials)
            .create_bucket()
            .bucket(bucket)
            .send()
            .await?;

        // The session expiry follows this short bearer token, so it starts inside the refresh window.
        let bearer = sign_token(seed, seed.user_id, None, 240)?;
        let http = reqwest::Client::new();
        let sessions = format!("{}/api/v1/access/s3/sessions", seed.base_url);
        let session: serde_json::Value = http
            .post(&sessions)
            .bearer_auth(&bearer)
            .json(&serde_json::json!({ "group_id": group.group_id }))
            .send()
            .await?
            .error_for_status()?
            .json()
            .await?;
        let field = |name: &str| {
            session[name]
                .as_str()
                .map(str::to_string)
                .ok_or_else(|| std::io::Error::other(format!("session misses {name}")))
        };
        let access_key = field("access_key_id")?;
        let session_credentials = Credentials::new(
            &access_key,
            field("secret_access_key")?,
            Some(field("session_token")?),
            None,
            "aruna-refresh-test",
        );
        let client = S3Client::from_conf(
            aws_sdk_s3::config::Builder::new()
                .behavior_version(BehaviorVersion::latest())
                .region(Region::new(AWS_REGION))
                .credentials_provider(session_credentials)
                .endpoint_url(endpoint.endpoint_url.clone())
                .force_path_style(true)
                .build(),
        );
        let created = client
            .create_multipart_upload()
            .bucket(bucket)
            .key("object.bin")
            .send()
            .await?;
        let upload_id = created
            .upload_id()
            .ok_or_else(|| std::io::Error::other("create multipart missing upload id"))?;
        let presigned = client
            .upload_part()
            .bucket(bucket)
            .key("object.bin")
            .upload_id(upload_id)
            .part_number(1)
            .presigned(PresigningConfig::expires_in(Duration::from_secs(120))?)
            .await?;

        // Only a renewed bearer token lets the refresh move the expiry later.
        let renewed = sign_token(seed, seed.user_id, None, 3600)?;
        http.post(format!("{sessions}/{access_key}/refresh"))
            .bearer_auth(&renewed)
            .send()
            .await?
            .error_for_status()?;

        let mut request = http.put(presigned.uri()).body(vec![b'p'; 5 * 1024 * 1024]);
        for (name, value) in presigned.headers() {
            request = request.header(name, value);
        }
        let response = request.send().await?;
        let status = response.status();
        let body = response.text().await?;
        assert_eq!(status, reqwest::StatusCode::OK, "{body}");
        Ok(())
    }
    .await
}

async fn multipart_listing_updates(seed: &SeedNode) -> TestResult<()> {
    let client = s3_group(seed, "s3-ops-multipart-listing").await?;

    async {
        let bucket = "s3-ops-multipart-listing";
        let key = "assembled.bin";
        let part_one = vec![b'a'; 5 * 1024 * 1024];
        let part_two = b"multipart-part-two".to_vec();
        client.create_bucket().bucket(bucket).send().await?;

        let created = client
            .create_multipart_upload()
            .bucket(bucket)
            .key(key)
            .send()
            .await?;
        let upload_id = created
            .upload_id()
            .ok_or_else(|| std::io::Error::other("create multipart missing upload id"))?
            .to_string();

        let uploaded_one = client
            .upload_part()
            .bucket(bucket)
            .key(key)
            .upload_id(&upload_id)
            .part_number(1)
            .body(ByteStream::from(part_one.clone()))
            .send()
            .await?;
        let uploaded_two = client
            .upload_part()
            .bucket(bucket)
            .key(key)
            .upload_id(&upload_id)
            .part_number(2)
            .body(ByteStream::from(part_two.clone()))
            .send()
            .await?;

        let uploads = client
            .list_multipart_uploads()
            .bucket(bucket)
            .send()
            .await?;
        assert_eq!(uploads.uploads().len(), 1);
        let open_upload = &uploads.uploads()[0];
        assert_eq!(open_upload.key(), Some(key));
        assert_eq!(open_upload.upload_id(), Some(upload_id.as_str()));

        let parts = client
            .list_parts()
            .bucket(bucket)
            .key(key)
            .upload_id(&upload_id)
            .send()
            .await?;
        assert_eq!(parts.parts().len(), 2);
        let listed_one = &parts.parts()[0];
        let listed_two = &parts.parts()[1];
        assert_eq!(listed_one.part_number(), Some(1));
        assert_eq!(listed_two.part_number(), Some(2));
        assert_eq!(listed_one.size(), Some(part_one.len() as i64));
        assert_eq!(listed_two.size(), Some(part_two.len() as i64));
        assert_eq!(listed_one.e_tag(), uploaded_one.e_tag());
        assert_eq!(listed_two.e_tag(), uploaded_two.e_tag());

        let completed = CompletedMultipartUpload::builder()
            .parts(
                CompletedPart::builder()
                    .part_number(1)
                    .set_e_tag(uploaded_one.e_tag().map(ToOwned::to_owned))
                    .build(),
            )
            .parts(
                CompletedPart::builder()
                    .part_number(2)
                    .set_e_tag(uploaded_two.e_tag().map(ToOwned::to_owned))
                    .build(),
            )
            .build();
        client
            .complete_multipart_upload()
            .bucket(bucket)
            .key(key)
            .upload_id(&upload_id)
            .multipart_upload(completed)
            .send()
            .await?;

        // The completed object is assembled from both parts.
        let object = client.get_object().bucket(bucket).key(key).send().await?;
        let bytes = object.body.collect().await?.into_bytes().to_vec();
        let mut expected = part_one.clone();
        expected.extend_from_slice(&part_two);
        assert_eq!(bytes, expected);

        // Part 2 is exactly its own bytes, after the larger part 1, on GET and HEAD alike.
        let total = expected.len();
        let part_range = format!("bytes {}-{}/{total}", part_one.len(), total - 1);
        let presign = || PresigningConfig::expires_in(Duration::from_secs(120));
        let get = client.get_object().bucket(bucket).key(key).part_number(2);
        let head = client.head_object().bucket(bucket).key(key).part_number(2);
        let answers = [
            send_presigned(get.presigned(presign()?).await?).await?,
            send_presigned(head.presigned(presign()?).await?).await?,
        ];
        for answer in &answers {
            assert_eq!(answer.status(), reqwest::StatusCode::PARTIAL_CONTENT);
            let length = part_two.len().to_string();
            assert_eq!(header_text(answer, "content-length"), Some(length));
            assert_eq!(
                header_text(answer, "content-range"),
                Some(part_range.clone())
            );
            assert_eq!(
                header_text(answer, "accept-ranges").as_deref(),
                Some("bytes")
            );
            let parts = header_text(answer, "x-amz-mp-parts-count");
            assert_eq!(parts.as_deref(), Some("2"));
        }
        let [get, _] = answers;
        assert_eq!(get.bytes().await?.to_vec(), part_two);
        let parsed = client.get_object().bucket(bucket).key(key).part_number(2);
        assert_eq!(parsed.send().await?.parts_count(), Some(2));

        // A part past the last one is unsatisfiable; a part with a Range is a bad request.
        let missing = client.head_object().bucket(bucket).key(key).part_number(3);
        let missing = send_presigned(missing.presigned(presign()?).await?).await?;
        assert_eq!(missing.status(), reqwest::StatusCode::RANGE_NOT_SATISFIABLE);
        let both = (client.get_object().bucket(bucket).key(key))
            .part_number(1)
            .range("bytes=0-1");
        let both = send_presigned(both.presigned(presign()?).await?).await?;
        assert_eq!(both.status(), reqwest::StatusCode::BAD_REQUEST);

        // A ranged HEAD describes the slice it names, and refuses one past the end.
        let ranged = (client.head_object().bucket(bucket).key(key)).range("bytes=0-9");
        let ranged = send_presigned(ranged.presigned(presign()?).await?).await?;
        assert_eq!(ranged.status(), reqwest::StatusCode::PARTIAL_CONTENT);
        assert_eq!(
            header_text(&ranged, "content-length").as_deref(),
            Some("10")
        );
        let slice = format!("bytes 0-9/{total}");
        assert_eq!(header_text(&ranged, "content-range"), Some(slice));
        let beyond = client.head_object().bucket(bucket).key(key);
        let beyond = beyond.range(format!("bytes={total}-"));
        let beyond = send_presigned(beyond.presigned(presign()?).await?).await?;
        assert_eq!(beyond.status(), reqwest::StatusCode::RANGE_NOT_SATISFIABLE);

        // The open upload is gone from the listing.
        let uploads_after = client
            .list_multipart_uploads()
            .bucket(bucket)
            .send()
            .await?;
        assert!(uploads_after.uploads().is_empty());

        // ListParts on a completed upload reports NoSuchUpload (matches AWS).
        let parts_after = client
            .list_parts()
            .bucket(bucket)
            .key(key)
            .upload_id(&upload_id)
            .send()
            .await;
        assert_eq!(
            service_error_code(&parts_after).as_deref(),
            Some("NoSuchUpload")
        );
        Ok(())
    }
    .await
}

/// The conditional headers of one read.
#[derive(Clone, Debug, Default)]
struct ReadHeaders {
    if_match: Option<String>,
    if_none_match: Option<String>,
    modified_since: Option<DateTime>,
    unmodified_since: Option<DateTime>,
}

/// The HTTP status of one answer; the SDK hides it in a success.
fn answer_status<T, E>(result: &Result<T, aws_sdk_s3::error::SdkError<E>>) -> Option<u16> {
    match result {
        Ok(_) => Some(200),
        Err(error) => error.raw_response().map(|answer| answer.status().as_u16()),
    }
}

/// The statuses a GET and a HEAD of `key` answer with `headers`.
async fn read_statuses(
    client: &S3Client,
    (bucket, key): (&str, &str),
    headers: &ReadHeaders,
) -> (Option<u16>, Option<u16>) {
    let get = (client.get_object().bucket(bucket).key(key))
        .set_if_match(headers.if_match.clone())
        .set_if_none_match(headers.if_none_match.clone())
        .set_if_modified_since(headers.modified_since)
        .set_if_unmodified_since(headers.unmodified_since)
        .send()
        .await;
    let head = (client.head_object().bucket(bucket).key(key))
        .set_if_match(headers.if_match.clone())
        .set_if_none_match(headers.if_none_match.clone())
        .set_if_modified_since(headers.modified_since)
        .set_if_unmodified_since(headers.unmodified_since)
        .send()
        .await;
    (answer_status(&get), answer_status(&head))
}

async fn conditional_reads(seed: &SeedNode) -> TestResult<()> {
    // GET and HEAD weigh all four validators alike, in RFC 9110 order, in whole seconds.
    let bucket = "s3-ops-conditional-reads";
    let key = "notes.txt";
    let client = s3_group(seed, bucket).await?;
    client.create_bucket().bucket(bucket).send().await?;
    let body = ByteStream::from_static(b"conditional");
    (client.put_object().bucket(bucket).key(key).body(body))
        .send()
        .await?;
    let head = client.head_object().bucket(bucket).key(key).send().await?;
    let same = Some(head.e_tag().ok_or("no ETag")?.to_string());
    let modified = *head.last_modified().ok_or("no Last-Modified")?;
    let earlier = DateTime::from_secs(modified.secs() - 3600);
    let other = Some("\"other\"".to_string());
    let none = ReadHeaders::default();
    let cases = [
        (
            ReadHeaders {
                if_none_match: same.clone(),
                ..none.clone()
            },
            304,
        ),
        (
            ReadHeaders {
                if_none_match: other.clone(),
                ..none.clone()
            },
            200,
        ),
        (
            ReadHeaders {
                modified_since: Some(modified),
                ..none.clone()
            },
            304,
        ),
        (
            ReadHeaders {
                modified_since: Some(earlier),
                ..none.clone()
            },
            200,
        ),
        (
            ReadHeaders {
                unmodified_since: Some(earlier),
                ..none.clone()
            },
            412,
        ),
        (
            ReadHeaders {
                unmodified_since: Some(modified),
                ..none.clone()
            },
            200,
        ),
        // If-Match decides over If-Unmodified-Since, If-None-Match over If-Modified-Since.
        (
            ReadHeaders {
                if_match: same.clone(),
                unmodified_since: Some(earlier),
                ..none.clone()
            },
            200,
        ),
        (
            ReadHeaders {
                if_none_match: other.clone(),
                modified_since: Some(modified),
                ..none.clone()
            },
            200,
        ),
        // A failed precondition answers before an unchanged object does.
        (
            ReadHeaders {
                if_match: other,
                if_none_match: same,
                ..none
            },
            412,
        ),
    ];
    for (headers, expected) in cases {
        let answered = read_statuses(&client, (bucket, key), &headers).await;
        assert_eq!(answered, (Some(expected), Some(expected)), "{headers:?}");
    }
    Ok(())
}

struct TouchBackend;

#[async_trait::async_trait]
impl aruna_compute::executor::ExecutorBackend for TouchBackend {
    fn kind(&self) -> aruna_core::compute::ExecutorKind {
        aruna_core::compute::ExecutorKind::Docker
    }
    fn run_identity(&self) -> aruna_core::compute::UserSpec {
        aruna_core::compute::NOBODY
    }
    async fn health(&self) -> Result<(), aruna_core::compute::BackendError> {
        Ok(())
    }
    async fn resolve_image(
        &self,
        image: &str,
        _cancel: &tokio_util::sync::CancellationToken,
    ) -> Result<String, aruna_core::compute::BackendError> {
        Ok(image.to_string())
    }
    async fn fence(
        &self,
        _context: &aruna_core::compute::FenceContext,
    ) -> Result<(), aruna_core::compute::BackendError> {
        Ok(())
    }
    async fn submit(
        &self,
        _context: &aruna_core::compute::FenceContext,
        _spec: &aruna_core::compute::TaskSpec,
        _cancel: &tokio_util::sync::CancellationToken,
    ) -> Result<aruna_core::compute::AttemptStatus, aruna_core::compute::BackendError> {
        Err(aruna_core::compute::BackendError::InvalidSpec(
            "unused".into(),
        ))
    }
    async fn status(
        &self,
        _context: &aruna_core::compute::FenceContext,
    ) -> Result<aruna_core::compute::AttemptStatus, aruna_core::compute::BackendError> {
        Err(aruna_core::compute::BackendError::InvalidSpec(
            "unused".into(),
        ))
    }
    async fn cancel(
        &self,
        _context: &aruna_core::compute::FenceContext,
    ) -> Result<aruna_core::compute::CancelEvidence, aruna_core::compute::BackendError> {
        Ok(aruna_core::compute::CancelEvidence::AlreadyGone)
    }
    async fn fetch_logs(
        &self,
        _context: &aruna_core::compute::FenceContext,
        _limits: &aruna_core::compute::LogLimits,
    ) -> Result<aruna_core::compute::LogTails, aruna_core::compute::BackendError> {
        Ok(Default::default())
    }
    async fn fetch_output(
        &self,
        _context: &aruna_core::compute::FenceContext,
        _path: &str,
    ) -> Result<aruna_core::compute::TaskOutput, aruna_core::compute::BackendError> {
        Err(aruna_core::compute::BackendError::InvalidSpec(
            "unused".into(),
        ))
    }
    async fn reconcile(
        &self,
        _context: &aruna_core::compute::FenceContext,
    ) -> aruna_core::compute::ReconcileEvidence {
        aruna_core::compute::ReconcileEvidence::Absent
    }
    async fn cleanup(
        &self,
        _context: &aruna_core::compute::FenceContext,
    ) -> Result<(), aruna_core::compute::BackendError> {
        Ok(())
    }
}

#[tokio::test]
async fn records_copy_touch() -> TestResult<()> {
    use aruna_compute::registry::ExecutorRegistry;
    use aruna_compute::session::SessionConfig;
    use aruna_core::compute::session::{EndReason, TouchedObject};
    use aruna_core::compute::{AttemptRef, FenceContext};
    use aruna_core::structs::execution::job::local::workspace_credential_id;
    use aruna_core::structs::placement::record::FIRST_GRANTABLE_HANDLE;
    use aruna_core::structured_id::{BucketId, PlacementHandle};
    use aruna_ops_data::s3::access::create::{CreateUserConfig, CreateUserOperation};
    use aruna_ops_data::testing::fresh_job_id;
    use aruna_runner::driver::drive;
    use shared::{S3Credentials, spawn_compute_seed};
    use std::sync::Arc;
    use std::time::SystemTime;

    let compute = Arc::new(ExecutorRegistry::new());
    let seed = spawn_compute_seed(compute.clone()).await?;
    let result = async {
        let token = create_bearer_token(
            seed.context.as_ref(),
            seed.user_id,
            seed.realm_id,
            seed.capabilities.clone(),
        )
        .await?;
        let group = create_group_http(&seed.base_url, &token, "s3-ops-touch").await?;
        let group_id = Ulid::from_string(&group.group_id)?;
        let job_id = fresh_job_id(
            PlacementHandle::new(FIRST_GRANTABLE_HANDLE)?,
            BucketId::new(0)?,
        )?;
        let bucket = "s3-ops-touch";
        let session = compute.sessions().open(
            SessionConfig {
                job_id: job_id.to_string(),
                public_job_id: job_id.to_string(),
                runtime: "python-notebook".to_string(),
                workspace_bucket: bucket.to_string(),
                executor_node_id: seed.api.get_node_id().to_string(),
                idle_after_ms: 600_000,
                credential_expires_ms: u64::MAX,
            },
            Arc::new(TouchBackend),
            FenceContext {
                attempt: AttemptRef::new(job_id.to_string().to_lowercase(), 1),
                attempt_epoch: 1,
                controller_generation: 1,
            },
        );
        let (access_key, secret, _) = drive(
            CreateUserOperation::new_with_key(
                CreateUserConfig {
                    user_identity: seed.user_id,
                    group_id,
                    expiry: SystemTime::now() + Duration::from_secs(3600),
                    path_restrictions: None,
                    issued_by: *seed.api.get_node_id().as_bytes(),
                    session: None,
                },
                workspace_credential_id(job_id),
                seed.net.credential_encryption_key(),
            ),
            seed.context.as_ref(),
        )
        .await?;
        let endpoint = seed.s3.as_ref().ok_or("missing S3 endpoint")?;
        let client = s3_client(
            endpoint,
            &S3Credentials {
                access_key_id: access_key,
                access_secret: secret.expose().to_string(),
            },
        );
        client.create_bucket().bucket(bucket).send().await?;
        client
            .put_object()
            .bucket(bucket)
            .key("src.bin")
            .body(ByteStream::from_static(b"hello"))
            .send()
            .await?;
        let created = client
            .create_multipart_upload()
            .bucket(bucket)
            .key("multi.bin")
            .send()
            .await?;
        let upload_id = created.upload_id().ok_or("no upload id")?;
        let part = client
            .upload_part()
            .bucket(bucket)
            .key("multi.bin")
            .upload_id(upload_id)
            .part_number(1)
            .body(ByteStream::from_static(b"parts"))
            .send()
            .await?;
        let completed = CompletedMultipartUpload::builder()
            .parts(
                CompletedPart::builder()
                    .part_number(1)
                    .set_e_tag(part.e_tag().map(str::to_string))
                    .build(),
            )
            .build();
        client
            .complete_multipart_upload()
            .bucket(bucket)
            .key("multi.bin")
            .upload_id(upload_id)
            .multipart_upload(completed)
            .send()
            .await?;
        client
            .copy_object()
            .bucket(bucket)
            .key("copied.bin")
            .copy_source(format!("{bucket}/src.bin"))
            .send()
            .await?;
        let copied = client
            .create_multipart_upload()
            .bucket(bucket)
            .key("part-copy.bin")
            .send()
            .await?;
        let copy_id = copied.upload_id().ok_or("no upload id")?;
        let part_copy = client
            .upload_part_copy()
            .bucket(bucket)
            .key("part-copy.bin")
            .upload_id(copy_id)
            .part_number(1)
            .copy_source(format!("{bucket}/copied.bin"))
            .send()
            .await?;
        let done_copy = CompletedMultipartUpload::builder()
            .parts(
                CompletedPart::builder()
                    .part_number(1)
                    .set_e_tag(
                        part_copy
                            .copy_part_result()
                            .and_then(|result| result.e_tag())
                            .map(str::to_string),
                    )
                    .build(),
            )
            .build();
        client
            .complete_multipart_upload()
            .bucket(bucket)
            .key("part-copy.bin")
            .upload_id(copy_id)
            .multipart_upload(done_copy)
            .send()
            .await?;
        let touched = session.touched();
        let has = |key: &str, op: &str| {
            touched.contains(&TouchedObject {
                bucket: bucket.to_string(),
                key: key.to_string(),
                operation: op.to_string(),
            })
        };
        assert!(has("multi.bin", "write"), "{touched:?}");
        assert!(has("src.bin", "read"), "{touched:?}");
        assert!(has("copied.bin", "write"), "{touched:?}");
        assert!(has("copied.bin", "read"), "{touched:?}");
        assert!(has("part-copy.bin", "write"), "{touched:?}");
        session.end(EndReason::Ended);
        compute.sessions().close(&session);
        Ok(())
    }
    .await;
    seed.shutdown().await;
    result
}
