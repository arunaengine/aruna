//! Tests key re-mapping by pattern: paged previews, conflicts, access and resumed job pages.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0
use super::*;
use crate::s3::bucket::rename::tests::{
    BUCKET, access, get, group, head_key, object, realm, setup, store_job,
};
use crate::tests::calls::record_node as node;
use aruna_core::effects::StorageEffect;
use aruna_core::events::{Event, StorageEvent};
use aruna_core::keyspaces::LINKED_JOB_KEYSPACE;
use aruna_ops_identity::auth::request_authorization::BucketAccessOperation;
use aruna_runner::driver::{DriverContext, drive};
use ulid::Ulid;

/// Stores a running remap job of the bucket that started at `started_ms`.
async fn begin(context: &DriverContext, started_ms: u64) {
    use aruna_core::structs::storage::linked_job::LinkedTask;
    store_job(context, LinkedTask::Remap(plan()), started_ms).await;
}

async fn stored(context: &DriverContext) -> LinkedJob {
    let value = get(context, LINKED_JOB_KEYSPACE, BUCKET.as_bytes().to_vec()).await;
    LinkedJob::from_bytes(&value.unwrap()).unwrap()
}

/// Runs one page of the stored job and answers the page and the job after it.
async fn step(
    context: &DriverContext,
    plan: &RemapPlan,
    scope: &RemapScope,
) -> (JobStep, LinkedJob) {
    let job = stored(context).await;
    let step = drive(RemapJobOperation::new(plan, scope, &job), context)
        .await
        .unwrap();
    (step, stored(context).await)
}

fn plan() -> RemapPlan {
    RemapPlan {
        from: String::new(),
        pattern: "*.faa.gz".to_string(),
        template: "proteins/{name}".to_string(),
        subfolders: false,
    }
}

async fn load(context: &DriverContext) -> Arc<BucketAccess> {
    let auth = access(context).await;
    let scope = (realm(), group(), node(4));
    let load = BucketAccessOperation::new(&auth, scope, BUCKET);
    Arc::new(drive(load, context).await.unwrap())
}

fn scope(access: &Arc<BucketAccess>) -> RemapScope {
    RemapScope {
        realm_id: realm(),
        group_id: group(),
        node_id: node(4),
        bucket: BUCKET.to_string(),
        access: access.clone(),
    }
}

/// Stores `count` heads named `f{index}.faa.gz` and a few other keys in one write.
async fn many(context: &DriverContext, count: usize) {
    let head = CurrentVersionPointer::new(Ulid::from_parts(10, 1))
        .to_bytes()
        .unwrap();
    let names = (0..count)
        .map(|index| format!("f{index:05}.faa.gz"))
        .chain(["notes.txt".to_string(), "sub/g.faa.gz".to_string()]);
    let writes = names
        .map(|key| {
            let value = head.clone().into();
            (BLOB_HEAD_KEYSPACE, head_key(&key).into(), value)
        })
        .collect();
    let event = context
        .storage_handle
        .send_storage_effect(StorageEffect::BatchWrite {
            writes,
            txn_id: None,
        })
        .await;
    assert!(matches!(
        event,
        Event::Storage(StorageEvent::BatchWriteResult { .. })
    ));
}

#[tokio::test]
async fn pages_every_key() {
    let (_directory, context) = setup().await;
    many(&context, 2500).await;
    let access = load(&context).await;
    let scope = scope(&access);
    let (mut after, mut seen) = (None, Vec::new());
    loop {
        let page = drive(
            RemapPreviewOperation::new(&plan(), &scope, (None, after, MAX_PAGE)),
            &context,
        )
        .await
        .unwrap();
        assert_eq!((page.total, page.complete), (2500, true));
        seen.extend(page.entries.iter().map(|entry| entry.from.clone()));
        match page.next {
            Some(next) => after = Some(next),
            None => break,
        }
    }
    let wanted: Vec<_> = (0..2500)
        .map(|index| format!("f{index:05}.faa.gz"))
        .collect();
    assert_eq!(seen, wanted);
    // A filter narrows the totals and the entries alike.
    let page = drive(
        RemapPreviewOperation::new(&plan(), &scope, (Some("f0001"), None, 5)),
        &context,
    )
    .await
    .unwrap();
    assert_eq!(page.total, 10);
    assert_eq!(page.entries.len(), 5);
    assert_eq!(page.entries[0].to, "proteins/f00010.faa.gz");
}

#[tokio::test]
async fn reports_collisions() {
    let (_directory, context) = setup().await;
    let (v1, v2, v3) = (
        Ulid::from_parts(10, 1),
        Ulid::from_parts(11, 1),
        Ulid::from_parts(12, 1),
    );
    object(&context, "a.faa.gz", &[v1], false).await;
    object(&context, "b.faa.gz", &[v2], false).await;
    object(&context, "proteins/b.faa.gz", &[v3], false).await;
    object(&context, "secret.faa.gz", &[v3], false).await;
    let access = load(&context).await;
    let scope = scope(&access);

    let page = drive(
        RemapPreviewOperation::new(&plan(), &scope, (None, None, DEFAULT_PAGE)),
        &context,
    )
    .await
    .unwrap();
    let reasons: Vec<_> = page
        .entries
        .iter()
        .map(|entry| (entry.from.as_str(), entry.conflict.is_some()))
        .collect();
    assert_eq!(
        reasons,
        [
            ("a.faa.gz", false),
            ("b.faa.gz", true),
            ("secret.faa.gz", false)
        ]
    );

    // The job moves the free key and keeps the taken one; nothing is overwritten.
    begin(&context, u64::MAX).await;
    let (page, job) = step(&context, &plan(), &scope).await;
    assert!(page.finished);
    assert_eq!((job.done, job.skipped), (2, 1));
    assert!(
        get(&context, BLOB_HEAD_KEYSPACE, head_key("a.faa.gz"))
            .await
            .is_none()
    );
    assert!(
        get(&context, BLOB_HEAD_KEYSPACE, head_key("b.faa.gz"))
            .await
            .is_some()
    );
    let kept = get(&context, BLOB_HEAD_KEYSPACE, head_key("proteins/b.faa.gz"))
        .await
        .unwrap();
    assert_eq!(
        CurrentVersionPointer::from_bytes(&kept).unwrap().version_id,
        v3
    );
}

#[tokio::test]
async fn skips_denied_keys() {
    let (_directory, context) = setup().await;
    let id = Ulid::from_parts(10, 1);
    object(&context, "secret/a.faa.gz", &[id], false).await;
    object(&context, "secret/b.faa.gz", &[id], false).await;
    let access = load(&context).await;
    let scope = scope(&access);
    let plan = RemapPlan {
        from: "secret/".to_string(),
        ..plan()
    };
    // Keys the caller may not read are neither counted nor shown, nor named by a cursor.
    let page = drive(
        RemapPreviewOperation::new(&plan, &scope, (None, None, 1)),
        &context,
    )
    .await
    .unwrap();
    assert_eq!((page.total, page.entries.len(), page.next), (0, 0, None));
    begin(&context, u64::MAX).await;
    let (page, job) = step(&context, &plan, &scope).await;
    assert_eq!((page.skipped, job.done), (2, 0));
    assert!(
        get(&context, BLOB_HEAD_KEYSPACE, head_key("secret/a.faa.gz"))
            .await
            .is_some()
    );
}

#[tokio::test]
async fn resumes_after_cursor() {
    let (_directory, context) = setup().await;
    many(&context, 600).await;
    let access = load(&context).await;
    let scope = scope(&access);
    begin(&context, u64::MAX).await;
    let (first, job) = step(&context, &plan(), &scope).await;
    assert_eq!((job.done, first.finished), (JOB_KEYS as u64, false));
    // A stale copy of the job, as after a pause meanwhile, moves nothing.
    let stale = LinkedJob {
        done: 7,
        ..job.clone()
    };
    let refused = drive(RemapJobOperation::new(&plan(), &scope, &stale), &context)
        .await
        .unwrap();
    assert_eq!(refused.cursor, stale.cursor);
    assert_eq!(stored(&context).await, job);
    // An interrupted job starts again from its stored cursor and redoes nothing.
    loop {
        let (page, _) = step(&context, &plan(), &scope).await;
        if page.finished {
            break;
        }
    }
    assert_eq!(stored(&context).await.done, 600);
    let page = drive(
        RemapPreviewOperation::new(&plan(), &scope, (None, None, MAX_PAGE)),
        &context,
    )
    .await
    .unwrap();
    assert_eq!(page.total, 0);
    assert!(
        get(
            &context,
            BLOB_HEAD_KEYSPACE,
            head_key("proteins/f00599.faa.gz")
        )
        .await
        .is_some()
    );
    // Keys written after the start stay.
    object(&context, "z.faa.gz", &[Ulid::from_parts(10, 1)], false).await;
    begin(&context, 0).await;
    let (late, job) = step(&context, &plan(), &scope).await;
    assert_eq!((late.skipped, job.done), (1, 0));
}

#[tokio::test]
async fn bounds_large_totals() {
    let (_directory, context) = setup().await;
    many(&context, TOTAL_SCAN).await;
    let access = load(&context).await;
    let scope = scope(&access);
    let page = drive(
        RemapPreviewOperation::new(&plan(), &scope, (None, None, DEFAULT_PAGE)),
        &context,
    )
    .await
    .unwrap();
    assert_eq!((page.total, page.complete), (TOTAL_SCAN as u64, false));
    assert_eq!(page.entries.len(), DEFAULT_PAGE);
    assert!(page.next.is_some());
    // A filter that matches nothing still stops at the key bound and names where.
    let page = drive(
        RemapPreviewOperation::new(&plan(), &scope, (Some("absent"), None, 100)),
        &context,
    )
    .await
    .unwrap();
    assert_eq!((page.total, page.complete), (0, false));
    assert!(page.entries.is_empty() && page.next.is_some());
}

#[tokio::test]
async fn counts_selected_keys() {
    let (_directory, context) = setup().await;
    many(&context, 3).await;
    let access = load(&context).await;
    let count = CountSelectedOperation::new(&plan(), &scope(&access), None);
    assert_eq!(drive(count, &context).await, Ok((3, true)));
}

#[tokio::test]
async fn invalid_plan_refused() {
    let (_directory, context) = setup().await;
    let access = load(&context).await;
    let mut bad = plan();
    bad.template = String::new();
    let mut preview = RemapPreviewOperation::new(&bad, &scope(&access), (None, None, 1));
    assert!(matches!(preview.first(), Err(RenameError::Invalid(_))));
}

// A release keeps only the keys that it covers, and one whose crate is gone keeps none.
#[tokio::test]
async fn releases_keep_keys() {
    use crate::s3::bucket::rename::tests::put;
    use aruna_core::keyspaces::BUCKET_RELEASE_KEYSPACE;
    use aruna_core::structs::storage::bucket_metadata::{
        ReleasePointer, release_key, release_marker,
    };

    let (_directory, context) = setup().await;
    let access = load(&context).await;
    let scope = scope(&access);
    let (current, gone) = (Ulid::from_parts(10, 1), Ulid::from_parts(10, 2));
    for key in ["db/a.faa.gz", "x/b.faa.gz", "db/release.json"] {
        object(&context, key, &[current], false).await;
    }
    let space = BUCKET_RELEASE_KEYSPACE;
    let marker = gone.to_bytes().to_vec();
    put(&context, space, release_marker(BUCKET), marker).await;
    for (id, prefix) in [(current, "db/"), (gone, "")] {
        let release = ReleasePointer {
            key: "db/release.json".to_string(),
            label: "1".to_string(),
            prefix: prefix.to_string(),
        };
        let row = release.to_bytes().unwrap();
        put(&context, space, release_key(BUCKET, id), row).await;
    }
    let plan = RemapPlan {
        subfolders: true,
        ..plan()
    };
    begin(&context, u64::MAX).await;
    let (page, job) = step(&context, &plan, &scope).await;
    assert_eq!(page.waiting, None);
    assert_eq!((job.done, job.skipped), (1, 1));
    let left = get(&context, BLOB_HEAD_KEYSPACE, head_key("db/a.faa.gz")).await;
    assert!(left.is_some());
    let moved = get(&context, BLOB_HEAD_KEYSPACE, head_key("x/b.faa.gz")).await;
    assert!(moved.is_none());
}
