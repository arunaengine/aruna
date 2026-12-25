//! Tests S3 copy: etags, versioned sources, metadata, range assembly and rejected copies.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use crate::shared;

use aws_sdk_s3::error::ProvideErrorMetadata;
use aws_sdk_s3::primitives::{ByteStream, DateTime};
use aws_sdk_s3::types::{
    CompletedMultipartUpload, CompletedPart, MetadataDirective, ObjectLockLegalHoldStatus,
    ObjectLockMode,
};
use shared::{SeedNode, TestResult, run_step, s3_group, spawn_complete_seed};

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

/// Runs the copy steps on one complete seed; each step owns its group and bucket.
#[tokio::test]
async fn shared_node_scenario() -> TestResult<()> {
    let seed = spawn_complete_seed().await?;
    let result = async {
        run_step("same_bucket_etag", same_bucket_etag(&seed)).await?;
        run_step("version_copy_old", version_copy_old(&seed)).await?;
        run_step("metadata_roundtrip", metadata_roundtrip(&seed)).await?;
        run_step("upload_headers_kept", upload_headers_kept(&seed)).await?;
        run_step("locks_are_refused", locks_are_refused(&seed)).await?;
        run_step("link_copy_metadata", link_copy_metadata(&seed)).await?;
        run_step("matching_etag_rejected", matching_etag_rejected(&seed)).await?;
        run_step("range_copy_assembles", range_copy_assembles(&seed)).await?;
        run_step("self_copy_rejected", self_copy_rejected(&seed)).await?;
        Ok(())
    }
    .await;
    seed.shutdown().await;
    result
}

async fn same_bucket_etag(seed: &SeedNode) -> TestResult<()> {
    let client = s3_group(seed, "s3-copy-same-bucket").await?;

    async {
        let bucket = "s3-copy-same-bucket";
        let body = b"copy object identical bytes".to_vec();
        client.create_bucket().bucket(bucket).send().await?;

        let source_put = client
            .put_object()
            .bucket(bucket)
            .key("source.txt")
            .body(ByteStream::from(body.clone()))
            .send()
            .await?;
        let source_etag = source_put.e_tag().map(ToOwned::to_owned);
        assert!(source_etag.is_some());

        let copy = client
            .copy_object()
            .bucket(bucket)
            .key("dest.txt")
            .copy_source(format!("{bucket}/source.txt"))
            .send()
            .await?;
        let copy_etag = copy
            .copy_object_result()
            .and_then(|result| result.e_tag())
            .map(ToOwned::to_owned);
        assert_eq!(copy_etag, source_etag);

        let dest = client
            .get_object()
            .bucket(bucket)
            .key("dest.txt")
            .send()
            .await?;
        let dest_etag = dest.e_tag().map(ToOwned::to_owned);
        let dest_bytes = dest.body.collect().await?.into_bytes().to_vec();
        assert_eq!(dest_etag, source_etag);
        assert_eq!(dest_bytes, body);
        Ok(())
    }
    .await
}

async fn version_copy_old(seed: &SeedNode) -> TestResult<()> {
    let client = s3_group(seed, "s3-copy-version-source").await?;

    async {
        let bucket = "s3-copy-version-source";
        let old_body = b"copy the old version bytes".to_vec();
        let new_body = b"the current version has different bytes".to_vec();
        client.create_bucket().bucket(bucket).send().await?;

        let old_put = client
            .put_object()
            .bucket(bucket)
            .key("obj.txt")
            .body(ByteStream::from(old_body.clone()))
            .send()
            .await?;
        let old_version = old_put
            .version_id()
            .ok_or_else(|| std::io::Error::other("first put missing version id"))?
            .to_string();

        client
            .put_object()
            .bucket(bucket)
            .key("obj.txt")
            .body(ByteStream::from(new_body.clone()))
            .send()
            .await?;

        let copy = client
            .copy_object()
            .bucket(bucket)
            .key("dest.txt")
            .copy_source(format!("{bucket}/obj.txt?versionId={old_version}"))
            .send()
            .await?;
        assert_eq!(copy.copy_source_version_id(), Some(old_version.as_str()));

        let dest = client
            .get_object()
            .bucket(bucket)
            .key("dest.txt")
            .send()
            .await?;
        let dest_bytes = dest.body.collect().await?.into_bytes().to_vec();
        assert_eq!(dest_bytes, old_body);
        Ok(())
    }
    .await
}

async fn metadata_roundtrip(seed: &SeedNode) -> TestResult<()> {
    let client = s3_group(seed, "s3-copy-metadata-replace").await?;

    async {
        let bucket = "s3-copy-metadata-replace";
        let mtime = "1753272000.123456789";
        let md5 = "XUFAKrxLKna5cZ2REBfFkg==";
        client.create_bucket().bucket(bucket).send().await?;
        client
            .put_object()
            .bucket(bucket)
            .key("source.txt")
            .metadata("mtime", mtime)
            .metadata("md5chksum", md5)
            .body(ByteStream::from_static(b"metadata replacement source"))
            .send()
            .await?;

        let head = client
            .head_object()
            .bucket(bucket)
            .key("source.txt")
            .send()
            .await?;
        assert_eq!(
            head.metadata()
                .and_then(|metadata| metadata.get("mtime"))
                .map(String::as_str),
            Some(mtime)
        );
        assert_eq!(
            head.metadata()
                .and_then(|metadata| metadata.get("md5chksum"))
                .map(String::as_str),
            Some(md5)
        );

        let get = client
            .get_object()
            .bucket(bucket)
            .key("source.txt")
            .send()
            .await?;
        assert_eq!(
            get.metadata()
                .and_then(|metadata| metadata.get("mtime"))
                .map(String::as_str),
            Some(mtime)
        );

        client
            .copy_object()
            .bucket(bucket)
            .key("dest.txt")
            .copy_source(format!("{bucket}/source.txt"))
            .send()
            .await?;
        let copied = client
            .head_object()
            .bucket(bucket)
            .key("dest.txt")
            .send()
            .await?;
        assert_eq!(
            copied
                .metadata()
                .and_then(|metadata| metadata.get("mtime"))
                .map(String::as_str),
            Some(mtime)
        );
        assert_eq!(
            copied
                .metadata()
                .and_then(|metadata| metadata.get("md5chksum"))
                .map(String::as_str),
            Some(md5)
        );

        let updated_mtime = "1753273000.987654321";
        client
            .copy_object()
            .bucket(bucket)
            .key("dest.txt")
            .copy_source(format!("{bucket}/dest.txt"))
            .metadata_directive(MetadataDirective::Replace)
            .metadata("mtime", updated_mtime)
            .send()
            .await?;
        let replaced = client
            .head_object()
            .bucket(bucket)
            .key("dest.txt")
            .send()
            .await?;
        assert_eq!(
            replaced
                .metadata()
                .and_then(|metadata| metadata.get("mtime"))
                .map(String::as_str),
            Some(updated_mtime)
        );
        assert!(
            replaced
                .metadata()
                .is_none_or(|metadata| !metadata.contains_key("md5chksum"))
        );

        let multipart = client
            .create_multipart_upload()
            .bucket(bucket)
            .key("multipart.txt")
            .metadata("mtime", mtime)
            .metadata("md5chksum", md5)
            .send()
            .await?;
        let upload_id = multipart
            .upload_id()
            .ok_or_else(|| std::io::Error::other("multipart upload missing upload id"))?;
        let part = client
            .upload_part()
            .bucket(bucket)
            .key("multipart.txt")
            .upload_id(upload_id)
            .part_number(1)
            .body(ByteStream::from_static(b"multipart metadata"))
            .send()
            .await?;
        client
            .complete_multipart_upload()
            .bucket(bucket)
            .key("multipart.txt")
            .upload_id(upload_id)
            .multipart_upload(
                CompletedMultipartUpload::builder()
                    .parts(
                        CompletedPart::builder()
                            .part_number(1)
                            .e_tag(part.e_tag().unwrap_or_default())
                            .build(),
                    )
                    .build(),
            )
            .send()
            .await?;
        let multipart_head = client
            .head_object()
            .bucket(bucket)
            .key("multipart.txt")
            .send()
            .await?;
        assert_eq!(
            multipart_head
                .metadata()
                .and_then(|metadata| metadata.get("mtime"))
                .map(String::as_str),
            Some(mtime)
        );
        assert_eq!(
            multipart_head
                .metadata()
                .and_then(|metadata| metadata.get("md5chksum"))
                .map(String::as_str),
            Some(md5)
        );

        Ok(())
    }
    .await
}

// The headers of an upload come back with HEAD and GET, also from a copy and an upload in parts. A
// copy that replaces the metadata has its own, and a signed link may ask for others.
async fn upload_headers_kept(seed: &SeedNode) -> TestResult<()> {
    let bucket = "s3-copy-upload-headers";
    let client = s3_group(seed, bucket).await?;
    client.create_bucket().bucket(bucket).send().await?;
    client
        .put_object()
        .bucket(bucket)
        .key("page")
        .content_encoding("gzip")
        .cache_control("max-age=60")
        .content_disposition("attachment")
        .content_language("de")
        .body(ByteStream::from_static(b"not really gzip"))
        .send()
        .await?;
    let copy = |key: &str| {
        let copy = client.copy_object().bucket(bucket).key(key);
        copy.copy_source(format!("{bucket}/page"))
    };
    copy("copy").send().await?;
    copy("replaced")
        .metadata_directive(MetadataDirective::Replace)
        .cache_control("no-store")
        .send()
        .await?;
    let parts = client.create_multipart_upload().bucket(bucket).key("parts");
    let created = parts.content_encoding("gzip").cache_control("max-age=60");
    let created = created.send().await?;
    let upload_id = created.upload_id().unwrap_or_default();
    let part = client.upload_part().bucket(bucket).key("parts");
    let part = part.upload_id(upload_id).part_number(1);
    let part = part.body(ByteStream::from_static(b"not really gzip"));
    let part = part.send().await?;
    let part = CompletedPart::builder()
        .part_number(1)
        .set_e_tag(part.e_tag);
    let upload = CompletedMultipartUpload::builder().parts(part.build());
    let complete = client.complete_multipart_upload().bucket(bucket);
    let complete = complete.key("parts").upload_id(upload_id);
    complete.multipart_upload(upload.build()).send().await?;

    for (key, encoding, cache, disposition) in [
        ("page", Some("gzip"), "max-age=60", Some("attachment")),
        ("copy", Some("gzip"), "max-age=60", Some("attachment")),
        ("replaced", None, "no-store", None),
        ("parts", Some("gzip"), "max-age=60", None),
    ] {
        let head = client.head_object().bucket(bucket).key(key).send().await?;
        let get = client.get_object().bucket(bucket).key(key).send().await?;
        assert_eq!(head.content_encoding(), encoding, "{key}");
        assert_eq!(get.content_encoding(), encoding, "{key}");
        assert_eq!(head.cache_control(), Some(cache), "{key}");
        assert_eq!(get.cache_control(), Some(cache), "{key}");
        assert_eq!(head.content_disposition(), disposition, "{key}");
        assert_eq!(get.content_disposition(), disposition, "{key}");
        assert!(head.metadata().is_none_or(|metadata| metadata.is_empty()));
        let bytes = get.body.collect().await?.into_bytes();
        assert_eq!(bytes.as_ref(), b"not really gzip", "{key}");
    }
    let asked = client.get_object().bucket(bucket).key("page");
    let asked = asked.response_content_disposition("inline").send().await?;
    assert_eq!(asked.content_disposition(), Some("inline"));
    let asked = client.head_object().bucket(bucket).key("page");
    let asked = asked.response_content_disposition("inline").send().await?;
    assert_eq!(asked.content_disposition(), Some("inline"));
    assert_eq!(asked.cache_control(), Some("max-age=60"));

    // A link that replaces the metadata brings headers of its own.
    let link = copy("link").metadata_directive(MetadataDirective::Replace);
    let link = link.content_disposition("inline").metadata("lab", "spire");
    let link = link.customize().mutate_request(|request| {
        request.headers_mut().insert("x-aruna-copy-mode", "link");
    });
    link.send().await?;
    let head = client.head_object().bucket(bucket).key("link");
    let head = head.send().await?;
    let get = client
        .get_object()
        .bucket(bucket)
        .key("link")
        .send()
        .await?;
    for (disposition, metadata) in [
        (head.content_disposition(), head.metadata()),
        (get.content_disposition(), get.metadata()),
    ] {
        assert_eq!(disposition, Some("inline"));
        let lab = metadata.and_then(|metadata| metadata.get("lab"));
        assert_eq!(lab.map(String::as_str), Some("spire"));
    }
    Ok(())
}

// Nothing here keeps a file from deletion, so every request for a lock is refused, not ignored.
async fn locks_are_refused(seed: &SeedNode) -> TestResult<()> {
    let bucket = "s3-copy-locks";
    let client = s3_group(seed, bucket).await?;
    let locked = client.create_bucket().bucket(bucket);
    let locked = locked.object_lock_enabled_for_bucket(true).send().await;
    let refused = Some("NotImplemented");
    assert_eq!(service_error_code(&locked).as_deref(), refused);
    client.create_bucket().bucket(bucket).send().await?;
    let put = |key: &str| {
        let put = client.put_object().bucket(bucket).key(key);
        put.body(ByteStream::from_static(b"kept"))
    };
    let until = DateTime::from_secs(4_102_444_800);
    let retained = put("kept")
        .object_lock_mode(ObjectLockMode::Compliance)
        .object_lock_retain_until_date(until);
    let retained = retained.send().await;
    assert_eq!(service_error_code(&retained).as_deref(), refused);
    let held = put("kept").object_lock_legal_hold_status(ObjectLockLegalHoldStatus::On);
    let held = held.send().await;
    assert_eq!(service_error_code(&held).as_deref(), refused);
    put("free").send().await?;
    let copy = client.copy_object().bucket(bucket).key("kept");
    let copy = copy.copy_source(format!("{bucket}/free"));
    let copy = copy.object_lock_legal_hold_status(ObjectLockLegalHoldStatus::On);
    let copy = copy.send().await;
    assert_eq!(service_error_code(&copy).as_deref(), refused);
    let parts = client.create_multipart_upload().bucket(bucket).key("kept");
    let parts = parts.object_lock_legal_hold_status(ObjectLockLegalHoldStatus::On);
    let parts = parts.send().await;
    assert_eq!(service_error_code(&parts).as_deref(), refused);
    let kept = client.head_object().bucket(bucket).key("kept").send().await;
    assert!(kept.is_err());
    Ok(())
}

// A copy of a link to a file with new metadata answers a GET with it, as it does a HEAD.
async fn link_copy_metadata(seed: &SeedNode) -> TestResult<()> {
    let bucket = "s3-copy-link-metadata";
    let client = s3_group(seed, bucket).await?;
    client.create_bucket().bucket(bucket).send().await?;
    client
        .put_object()
        .bucket(bucket)
        .key("target")
        .content_type("text/plain")
        .body(ByteStream::from_static(b"linked bytes"))
        .send()
        .await?;
    client
        .copy_object()
        .bucket(bucket)
        .key("link")
        .copy_source(format!("{bucket}/target"))
        .customize()
        .mutate_request(|request| {
            request.headers_mut().insert("x-aruna-copy-mode", "link");
        })
        .send()
        .await?;
    client
        .copy_object()
        .bucket(bucket)
        .key("copy")
        .copy_source(format!("{bucket}/link"))
        .metadata_directive(MetadataDirective::Replace)
        .content_type("text/csv")
        .metadata("lab", "spire")
        .send()
        .await?;
    for (key, content_type, lab) in [
        ("copy", "text/csv", Some("spire")),
        ("link", "text/plain", None),
    ] {
        let head = client.head_object().bucket(bucket).key(key).send().await?;
        let get = client.get_object().bucket(bucket).key(key).send().await?;
        assert_eq!(head.content_type(), Some(content_type), "{key}");
        assert_eq!(get.content_type(), Some(content_type), "{key}");
        assert!(head.version_id().is_some() && head.last_modified().is_some());
        assert_eq!(get.version_id(), head.version_id(), "{key}");
        assert_eq!(get.last_modified(), head.last_modified(), "{key}");
        let early = client.get_object().bucket(bucket).key(key);
        let early = early
            .if_unmodified_since(DateTime::from_secs(1))
            .send()
            .await;
        let code = service_error_code(&early);
        assert_eq!(code.as_deref(), Some("PreconditionFailed"), "{key}");
        let stored = get.metadata().and_then(|metadata| metadata.get("lab"));
        assert_eq!(stored.map(String::as_str), lab, "{key}");
        let bytes = get.body.collect().await?.into_bytes();
        assert_eq!(bytes.as_ref(), b"linked bytes", "{key}");
    }
    Ok(())
}

async fn matching_etag_rejected(seed: &SeedNode) -> TestResult<()> {
    let client = s3_group(seed, "s3-copy-precondition").await?;

    async {
        let bucket = "s3-copy-precondition";
        client.create_bucket().bucket(bucket).send().await?;

        let source_put = client
            .put_object()
            .bucket(bucket)
            .key("src.txt")
            .body(ByteStream::from_static(b"precondition source bytes"))
            .send()
            .await?;
        let source_etag = source_put
            .e_tag()
            .ok_or_else(|| std::io::Error::other("source put missing etag"))?
            .to_string();

        let copy = client
            .copy_object()
            .bucket(bucket)
            .key("dest.txt")
            .copy_source(format!("{bucket}/src.txt"))
            .copy_source_if_none_match(source_etag)
            .send()
            .await;
        assert_eq!(
            service_error_code(&copy).as_deref(),
            Some("PreconditionFailed")
        );

        // The precondition failure must not create a destination object.
        let dest = client
            .get_object()
            .bucket(bucket)
            .key("dest.txt")
            .send()
            .await;
        assert_eq!(service_error_code(&dest).as_deref(), Some("NoSuchKey"));
        Ok(())
    }
    .await
}

async fn range_copy_assembles(seed: &SeedNode) -> TestResult<()> {
    let client = s3_group(seed, "s3-copy-upload-part").await?;

    async {
        let bucket = "s3-copy-upload-part";
        let source_body = b"ABCDEFGHIJKLMNOPQRSTUVWXYZ".to_vec();
        let first_part = vec![b'f'; 5 * 1024 * 1024];
        client.create_bucket().bucket(bucket).send().await?;

        client
            .put_object()
            .bucket(bucket)
            .key("source.txt")
            .body(ByteStream::from(source_body.clone()))
            .send()
            .await?;

        let created = client
            .create_multipart_upload()
            .bucket(bucket)
            .key("assembled.txt")
            .send()
            .await?;
        let upload_id = created
            .upload_id()
            .ok_or_else(|| std::io::Error::other("create multipart missing upload id"))?
            .to_string();

        let part_one = client
            .upload_part()
            .bucket(bucket)
            .key("assembled.txt")
            .upload_id(&upload_id)
            .part_number(1)
            .body(ByteStream::from(first_part.clone()))
            .send()
            .await?;

        let part_two = client
            .upload_part_copy()
            .bucket(bucket)
            .key("assembled.txt")
            .upload_id(&upload_id)
            .part_number(2)
            .copy_source(format!("{bucket}/source.txt"))
            .copy_source_range("bytes=0-4")
            .send()
            .await?;
        let part_two_etag = part_two
            .copy_part_result()
            .and_then(|result| result.e_tag())
            .map(ToOwned::to_owned);
        assert!(part_two_etag.is_some());

        let completed = CompletedMultipartUpload::builder()
            .parts(
                CompletedPart::builder()
                    .part_number(1)
                    .set_e_tag(part_one.e_tag().map(ToOwned::to_owned))
                    .build(),
            )
            .parts(
                CompletedPart::builder()
                    .part_number(2)
                    .set_e_tag(part_two_etag)
                    .build(),
            )
            .build();
        client
            .complete_multipart_upload()
            .bucket(bucket)
            .key("assembled.txt")
            .upload_id(&upload_id)
            .multipart_upload(completed)
            .send()
            .await?;

        let assembled = client
            .get_object()
            .bucket(bucket)
            .key("assembled.txt")
            .send()
            .await?;
        let assembled_bytes = assembled.body.collect().await?.into_bytes().to_vec();
        let mut expected = first_part.clone();
        expected.extend_from_slice(&source_body[0..=4]);
        assert_eq!(assembled_bytes, expected);
        Ok(())
    }
    .await
}

async fn self_copy_rejected(seed: &SeedNode) -> TestResult<()> {
    let client = s3_group(seed, "s3-copy-self").await?;

    async {
        let bucket = "s3-copy-self";
        client.create_bucket().bucket(bucket).send().await?;
        client
            .put_object()
            .bucket(bucket)
            .key("obj.txt")
            .body(ByteStream::from_static(b"self copy body"))
            .send()
            .await?;

        let copy = client
            .copy_object()
            .bucket(bucket)
            .key("obj.txt")
            .copy_source(format!("{bucket}/obj.txt"))
            .send()
            .await;
        assert_eq!(service_error_code(&copy).as_deref(), Some("InvalidRequest"));
        Ok(())
    }
    .await
}
