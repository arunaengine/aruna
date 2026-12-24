//! Provider bucket limits on a real S3 endpoint: full buckets open the next one end to end.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::linked_import::{
    BUCKET, TestContext, content, current, location, place_at, run_rule, setup_link, upload,
};
use aruna_clock::unix_timestamp_millis;
use aruna_core::effects::BlobEffect;
use aruna_core::events::BlobEvent;
use aruna_core::keyspaces::STORAGE_BACKEND_KEYSPACE;
use aruna_core::structs::storage::backend_import::PLAIN_PATTERN;
use aruna_core::structs::storage::blob::{BackendLocation, BackendRef};
use aruna_core::structs::storage::group_backend::GroupStorage;
use aruna_core::structs::storage::overflow::BucketLimits;
use aruna_ops_data::s3::bucket::delete::DeleteBucketOperation;
use aruna_ops_data::s3::imports::overflow::{
    OverflowStatus, ReadOverflowOperation, SetOverflowOperation,
};
use aruna_ops_data::s3::object::delete::{DeleteObjectInput, DeleteObjectOperation};
use aruna_ops_identity::groups::backends::{backend_key, record_writes};
use aruna_ops_work::jobs::backend_import::schedule::RunDueOperation;
use aruna_runner::driver::drive;
use aruna_runner::testing::{read_value, write_entries};
use std::time::{Duration, SystemTime};
use ulid::Ulid;

/// A node whose bucket is linked 1:1 to a new provider bucket.
async fn linked() -> TestContext {
    let context = setup_link("", PLAIN_PATTERN).await;
    assert_eq!(context.rule.mapped_bucket(), Some(context.folder.as_str()));
    context
}

/// Lets each provider bucket of the bucket hold `max_objects` files.
async fn limit(context: &TestContext, max_objects: u64) {
    let limits = BucketLimits {
        max_objects: Some(max_objects),
        max_bytes: None,
    };
    let (bucket, now) = (BUCKET.to_string(), SystemTime::now());
    let set = SetOverflowOperation::new(context.group_id, bucket, Some(limits), now);
    drive(set, &context.driver).await.unwrap();
}

async fn status(context: &TestContext) -> OverflowStatus {
    let read = ReadOverflowOperation::new(context.group_id, BUCKET.to_string());
    let status = drive(read, &context.driver).await.unwrap();
    assert_eq!(status.failure, None);
    status
}

/// Each provider bucket with its files and whether it takes new ones.
fn shown(status: &OverflowStatus) -> Vec<(&str, u64, bool)> {
    let buckets = status.buckets.iter();
    buckets
        .map(|found| (found.bucket.as_str(), found.objects.unwrap(), found.open))
        .collect()
}

/// Runs the import schedule, which a write that fills a provider bucket wakes. Answers when it
/// looks again.
async fn run_schedule(context: &TestContext) -> Option<Duration> {
    let serving = Some((context.node_id, context.auth.realm_id));
    let due = RunDueOperation::new(context.node_id, 1, unix_timestamp_millis(), serving);
    drive(due, &context.driver).await.unwrap()
}

/// The storage's answer to `effect`.
async fn ask(context: &TestContext, effect: BlobEffect) -> BlobEvent {
    let blob = context.driver.blob_handle.as_ref().unwrap();
    let event = blob.send_blob_effect(effect).await;
    event.into_blob().expect("an answer of the storage")
}

#[tokio::test]
#[ignore = "requires a real S3 endpoint (ARUNA_TEST_S3_* variables)"]
async fn s3_splits_existing() {
    // A bucket with more files than its first limit gets the next provider bucket at once.
    let context = linked().await;
    let mut files = Vec::new();
    for (key, text) in [("a.txt", "one"), ("sub/b.txt", "two"), ("c.txt", "three")] {
        let put = upload(&context, key, text.as_bytes()).await;
        files.push((key, text, put.version_id));
    }
    limit(&context, 2).await;
    let (first, second) = (&context.folder, format!("{}-2", context.folder));
    let expected = [(first.as_str(), 3, false), (second.as_str(), 0, true)];
    assert_eq!(shown(&status(&context).await), expected);

    // The files stay where they are and read back.
    for (key, text, id) in &files {
        let kept = location(&context, key, *id).await;
        assert_eq!(kept.backend_path, format!("{first}/{key}"));
        assert_eq!(content(&context, key, *id).await, text.as_bytes());
    }

    // A new key goes to the second provider bucket, an overwrite stays in the first. A storage
    // without versions keeps the replaced file, so the new one is named beside it there.
    let new = upload(&context, "new.txt", b"four").await;
    assert_eq!(new.location.backend_path, format!("{second}/new.txt"));
    let again = upload(&context, "a.txt", b"five").await;
    let path = &again.location.backend_path;
    assert!(path.starts_with(&format!("{first}/a.txt")), "{path}");
    for (key, text, put) in [("new.txt", "four", &new), ("a.txt", "five", &again)] {
        assert_eq!(current(&context, key).await, Some(put.version_id));
        let bytes = content(&context, key, put.version_id).await;
        assert_eq!(bytes, text.as_bytes());
    }
    let (key, text, replaced) = files[0];
    assert_eq!(content(&context, key, replaced).await, text.as_bytes());
    // The new key is the one file of the second provider bucket.
    assert_eq!(status(&context).await.buckets[1].objects, Some(1));
}

#[tokio::test]
#[ignore = "requires a real S3 endpoint (ARUNA_TEST_S3_* variables)"]
async fn s3_fills_buckets() {
    // Uploads one after another fill each provider bucket exactly to its limit of two files.
    let context = linked().await;
    limit(&context, 2).await;
    let mut files = Vec::new();
    for at in 0..5 {
        let (key, text) = (format!("{at}.txt"), format!("file {at}"));
        let put = upload(&context, &key, text.as_bytes()).await;
        files.push((key, text, put));
        let next = run_schedule(&context).await;
        assert!(next.is_some(), "limits keep the schedule awake");
    }
    let first = &context.folder;
    let names = [first.clone(), format!("{first}-2"), format!("{first}-3")];
    let found = status(&context).await;
    let expected = [
        (names[0].as_str(), 2, false),
        (names[1].as_str(), 2, false),
        (names[2].as_str(), 1, true),
    ];
    assert_eq!(shown(&found), expected);
    for (at, (key, text, put)) in files.iter().enumerate() {
        let path = format!("{}/{key}", names[at / 2]);
        assert_eq!(put.location.backend_path, path);
        let bytes = content(&context, key, put.version_id).await;
        assert_eq!(bytes, text.as_bytes());
    }

    // An import run of each link knows every file already.
    for (tag, link) in (0xB1..).zip(&found.buckets) {
        let run = run_rule(&context, link.import_id, tag).await;
        assert_eq!(run, (0, link.objects.unwrap(), 0), "{}", link.bucket);
    }
    assert_eq!(shown(&status(&context).await), expected);
}

#[tokio::test]
#[ignore = "requires a real S3 endpoint (ARUNA_TEST_S3_* variables)"]
async fn s3_imports_overflow() {
    // A file another client places in the second provider bucket is imported from there.
    let context = linked().await;
    upload(&context, "a.txt", b"one").await;
    limit(&context, 1).await;
    let found = status(&context).await;
    let link = found.buckets.last().unwrap();
    assert_eq!(link.bucket, format!("{}-2", context.folder));
    let path = format!("{}/in/b.txt", link.bucket);
    place_at(&context, path.clone(), b"from elsewhere").await;

    let run = run_rule(&context, link.import_id, 0xC3).await;

    assert_eq!(run, (1, 0, 0));
    let id = current(&context, "in/b.txt").await.unwrap();
    let read = location(&context, "in/b.txt", id).await;
    assert_eq!(read.backend_path, path);
    let bytes = content(&context, "in/b.txt", id).await;
    assert_eq!(bytes, b"from elsewhere");
    // An imported file counts like an uploaded one, so the next look opens a third bucket.
    run_schedule(&context).await;
    let (first, third) = (&context.folder, format!("{}-3", context.folder));
    let expected = [
        (first.as_str(), 1, false),
        (link.bucket.as_str(), 1, false),
        (third.as_str(), 0, true),
    ];
    assert_eq!(shown(&status(&context).await), expected);
}

#[tokio::test]
#[ignore = "requires a real S3 endpoint (ARUNA_TEST_S3_* variables)"]
async fn s3_skips_used() {
    // The second name holds files of somebody else, the third only a test object left behind.
    let context = linked().await;
    upload(&context, "a.txt", b"one").await;
    let name = |number| format!("{}-{number}", context.folder);
    let probe = format!("_aruna_backend_probe/{}", context.rule.backend_id);
    for (number, path) in [(2, "backups/data"), (3, probe.as_str())] {
        let ensure = BlobEffect::EnsureBucket {
            backend: BackendRef::Group(context.rule.backend_id),
            bucket: name(number),
            unused: false,
        };
        let ready = ask(&context, ensure).await;
        assert!(matches!(
            ready,
            BlobEvent::BucketReady { created: true, .. }
        ));
        place_at(&context, format!("{}/{path}", name(number)), b"kept").await;
    }

    limit(&context, 1).await;

    let (first, third) = (&context.folder, name(3));
    let expected = [(first.as_str(), 1, false), (third.as_str(), 0, true)];
    assert_eq!(shown(&status(&context).await), expected);
    // Nothing was written to the used one, and the test object is gone.
    assert_eq!(
        keys(&context, &name(2)).await,
        [format!("{}/backups/data", name(2))]
    );
    assert!(keys(&context, &third).await.is_empty());
}

#[tokio::test]
#[ignore = "requires a real S3 endpoint (ARUNA_TEST_S3_* variables)"]
async fn s3_deletes_buckets() {
    // Deleting the emptied bucket on a `delete_empty` storage removes both provider buckets.
    let context = linked().await;
    allow_delete(&context).await;
    let first = upload(&context, "a.txt", b"one").await;
    limit(&context, 1).await;
    let second = upload(&context, "b.txt", b"two").await;
    let buckets = status(&context).await.buckets;
    assert_eq!(buckets.len(), 2);
    purge(&context, "a.txt", first.version_id).await;
    purge(&context, "b.txt", second.version_id).await;
    // Without versions no name proves the bytes to delete, so the owner removes the files.
    for found in &buckets {
        assert!(exists(&context, &found.bucket).await);
        empty(&context, &found.bucket, &first.location).await;
    }

    let delete = DeleteBucketOperation::new(BUCKET.to_string());
    drive(delete, &context.driver).await.unwrap();
    // Nothing is left to look at once both provider buckets are gone.
    assert_eq!(run_schedule(&context).await, None);

    let storage = stored(&context).await;
    for found in &buckets {
        assert!(!exists(&context, &found.bucket).await, "{}", found.bucket);
        assert_eq!(storage.bucket_state(&found.bucket), None);
    }
}

/// The storage record of the group.
async fn stored(context: &TestContext) -> GroupStorage {
    let key = backend_key(context.rule.backend_id).to_vec();
    let storage = &context.driver.storage_handle;
    let value = read_value(storage, STORAGE_BACKEND_KEYSPACE, key).await;
    GroupStorage::from_bytes(&value.unwrap()).unwrap()
}

/// Lets a deleted bucket take the empty provider buckets Aruna created with it.
async fn allow_delete(context: &TestContext) {
    let mut record = stored(context).await;
    let mode = ("bucket_delete".to_string(), "delete_empty".to_string());
    record.public_config.extend([mode]);
    let rows = record_writes(&record).unwrap();
    write_entries(&context.driver.storage_handle, rows).await;
}

/// Deletes version `id` of `key` for good.
pub(super) async fn purge(context: &TestContext, key: &str, id: Ulid) {
    let delete = DeleteObjectOperation::new(DeleteObjectInput {
        bucket: BUCKET.to_string(),
        key: key.to_string(),
        version_id: Some(id),
        group_id: context.group_id,
        realm_id: context.auth.realm_id,
        node_id: context.node_id,
        deleted_by: context.auth.user_id,
    });
    drive(delete, &context.driver).await.unwrap();
}

/// Deletes the one file of provider bucket `bucket`; `like` is a file of the same storage.
async fn empty(context: &TestContext, bucket: &str, like: &BackendLocation) {
    let list = BlobEffect::ListExternal {
        backend: like.backend.clone(),
        prefix: format!("{bucket}/"),
        start_after: None,
        limit: 10,
    };
    let BlobEvent::ExternalListed { mut objects, .. } = ask(context, list).await else {
        panic!("{bucket} could not be listed")
    };
    let file = objects.pop().unwrap();
    assert!(objects.is_empty(), "{objects:?}");
    let delete = BlobEffect::DeletePlain {
        location: BackendLocation {
            backend_path: file.key,
            blob_size: file.size,
            ..like.clone()
        },
        version: String::new(),
        etag: file.etag,
    };
    let deleted = ask(context, delete).await;
    assert!(
        matches!(deleted, BlobEvent::DeleteFinished),
        "{bucket}: {deleted:?}"
    );
}

/// The paths of the files in provider bucket `bucket`.
async fn keys(context: &TestContext, bucket: &str) -> Vec<String> {
    let list = BlobEffect::ListExternal {
        backend: BackendRef::Group(context.rule.backend_id),
        prefix: format!("{bucket}/"),
        start_after: None,
        limit: 10,
    };
    let BlobEvent::ExternalListed { objects, .. } = ask(context, list).await else {
        panic!("{bucket} could not be listed")
    };
    objects.into_iter().map(|object| object.key).collect()
}

/// Whether the storage has provider bucket `bucket`.
async fn exists(context: &TestContext, bucket: &str) -> bool {
    let head = BlobEffect::HeadBucket {
        backend: BackendRef::Group(context.rule.backend_id),
        bucket: bucket.to_string(),
    };
    match ask(context, head).await {
        BlobEvent::BucketExists { exists, .. } => exists,
        other => panic!("{bucket} could not be checked: {other:?}"),
    }
}
