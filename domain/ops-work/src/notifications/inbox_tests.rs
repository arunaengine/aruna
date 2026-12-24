//! Tests inbox upserts: indexes, duplicates, late notices, recipients and transient caps.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::*;
use crate::notifications::holder::{HolderAnswer, HolderRead, HolderReadOperation};
use crate::tests::notifications::{context, record, seed, temp_storage, user};
use aruna_core::effects::StorageEffect;
use aruna_core::events::{Event, StorageEvent};
use aruna_core::keyspaces::{NOTIFICATION_INBOX_KEYSPACE, PRUNE_INDEX_KEYSPACE};
use aruna_core::storage_entries::inbox_update_entry;
use aruna_core::structs::execution::notification::NotificationClass;
use aruna_runner::driver::{drive, drive_retry};
use aruna_storage::storage::handle::StorageHandle;

async fn upsert_with_report(
    storage: &StorageHandle,
    records: &[NotificationRecord],
) -> Result<InboxWriteOutcome, InboxError> {
    let upsert = UpsertInboxOperation::new(records.to_vec());
    drive(upsert, &context(storage)).await
}

async fn upsert_inbox_records(
    storage: &StorageHandle,
    records: &[NotificationRecord],
) -> Result<usize, InboxError> {
    upsert_with_report(storage, records)
        .await
        .map(|outcome| outcome.written)
}

fn make_record() -> NotificationRecord {
    record(user(1, 2), NotificationClass::Direct, 1_000)
}

fn transient_record() -> NotificationRecord {
    let mut record = make_record();
    record.class = NotificationClass::Transient;
    record
}

async fn read_primary(storage: &StorageHandle, record: &NotificationRecord) -> Option<Vec<u8>> {
    match storage
        .send_storage_effect(StorageEffect::Read {
            key_space: NOTIFICATION_INBOX_KEYSPACE,
            key: notification_inbox_key(
                record.recipient,
                record.created_at_ms,
                record.notification_id,
            ),
            txn_id: None,
        })
        .await
    {
        Event::Storage(StorageEvent::ReadResult { value, .. }) => value.map(|v| v.to_vec()),
        other => panic!("unexpected read event: {other:?}"),
    }
}

async fn count_keyspace(storage: &StorageHandle, key_space: KeySpace) -> usize {
    match storage
        .send_storage_effect(StorageEffect::Iter {
            key_space,
            prefix: None,
            start: None,
            limit: 1024,
            txn_id: None,
        })
        .await
    {
        Event::Storage(StorageEvent::IterResult { values, .. }) => values.len(),
        other => panic!("unexpected iter event: {other:?}"),
    }
}

#[tokio::test]
async fn upsert_writes_indexes() {
    let (_dir, storage) = temp_storage();
    let record = make_record();

    assert_eq!(
        upsert_inbox_records(&storage, std::slice::from_ref(&record)).await,
        Ok(1)
    );

    let stored = read_primary(&storage, &record).await.expect("primary row");
    assert_eq!(
        NotificationRecord::from_bytes(&stored).expect("decodes"),
        record
    );
    assert_eq!(count_keyspace(&storage, PRUNE_INDEX_KEYSPACE).await, 1);
}

/// A bucket deletion removes the recipient's earlier notices about the bucket, stored or in
/// the same batch, wakes the recipient and is itself never stored.
#[tokio::test]
async fn deletion_purges_bucket() {
    let (_dir, storage) = temp_storage();
    let (recipient, other) = (user(1, 2), user(1, 3));
    let node_id = iroh::SecretKey::from_bytes(&[7; 32]).public();
    let group_id = ulid::Ulid::from_parts(1, 1);
    let notice = |recipient, bucket: &str, at| {
        let kind = NotificationKind::ShareUpload {
            share_id: ulid::Ulid::generate(),
            node_id,
            group_id,
            bucket: bucket.to_string(),
            key: "key".to_string(),
            size_bytes: 1,
        };
        NotificationRecord::new(
            ulid::Ulid::generate(),
            recipient,
            NotificationClass::Direct,
            kind,
            at,
        )
    };
    let gone = notice(recipient, "raw", 1_000);
    let kept = [
        notice(recipient, "other", 1_000),
        notice(other, "raw", 1_000),
        make_record(),
    ];
    let stored = [vec![gone.clone()], kept.to_vec()].concat();
    assert_eq!(upsert_inbox_records(&storage, &stored).await, Ok(4));

    let deletion = NotificationRecord::new(
        ulid::Ulid::generate(),
        recipient,
        NotificationClass::Direct,
        NotificationKind::BucketDeleted {
            bucket: "raw".to_string(),
            node_id,
            group_id,
        },
        2_000,
    );
    let late = notice(recipient, "raw", 1_500);
    let batch = [late.clone(), deletion.clone()];
    let outcome = upsert_with_report(&storage, &batch).await.unwrap();
    assert_eq!(outcome.written, 0);
    assert_eq!(outcome.purged, 1);
    assert_eq!(outcome.recipients, vec![recipient]);
    for record in [&gone, &late, &deletion] {
        assert_eq!(read_primary(&storage, record).await, None);
    }
    for record in &kept {
        assert!(read_primary(&storage, record).await.is_some());
    }
    assert_eq!(count_keyspace(&storage, PRUNE_INDEX_KEYSPACE).await, 3);
    // A redelivered deletion finds nothing left.
    let again = upsert_with_report(&storage, &[deletion]).await.unwrap();
    assert_eq!(again, InboxWriteOutcome::default());
}

/// A notice from before a bucket's deletion that arrives after it stays dropped, while a
/// later notice about a bucket of the same name is stored.
#[tokio::test]
async fn late_notice_dropped() {
    let (_dir, storage) = temp_storage();
    let recipient = user(1, 2);
    let node_id = iroh::SecretKey::from_bytes(&[7; 32]).public();
    let group_id = ulid::Ulid::from_parts(1, 1);
    let record = |kind, at| {
        NotificationRecord::new(
            ulid::Ulid::generate(),
            recipient,
            NotificationClass::Direct,
            kind,
            at,
        )
    };
    let notice = |bucket: &str, at| {
        let kind = NotificationKind::ShareUpload {
            share_id: ulid::Ulid::generate(),
            node_id,
            group_id,
            bucket: bucket.to_string(),
            key: "key".to_string(),
            size_bytes: 1,
        };
        record(kind, at)
    };
    let deleted = NotificationKind::BucketDeleted {
        bucket: "raw".to_string(),
        node_id,
        group_id,
    };
    let deletion = upsert_with_report(&storage, &[record(deleted, 2_000)]).await;
    assert_eq!(deletion.unwrap().cutoffs, 1);

    let late = upsert_with_report(&storage, &[notice("raw", 1_500)]).await;
    assert_eq!(late.unwrap().written, 0);
    let kept = [notice("raw", 2_500), notice("other", 1_500)];
    assert_eq!(upsert_inbox_records(&storage, &kept).await, Ok(2));
    assert_eq!(
        count_keyspace(&storage, NOTIFICATION_INBOX_KEYSPACE).await,
        2
    );
}

#[tokio::test]
async fn duplicate_upsert_noop() {
    let (_dir, storage) = temp_storage();
    let record = make_record();

    assert_eq!(
        upsert_inbox_records(&storage, std::slice::from_ref(&record)).await,
        Ok(1)
    );
    assert_eq!(
        upsert_inbox_records(&storage, std::slice::from_ref(&record)).await,
        Ok(0)
    );
    assert_eq!(
        count_keyspace(&storage, NOTIFICATION_INBOX_KEYSPACE).await,
        1
    );
}

#[tokio::test]
async fn reporting_lists_recipients() {
    let (_dir, storage) = temp_storage();
    let record = make_record();

    let fresh = upsert_with_report(&storage, std::slice::from_ref(&record))
        .await
        .expect("fresh write");
    assert_eq!(fresh.written, 1);
    assert_eq!(fresh.recipients, vec![record.recipient]);

    let rewrite = upsert_with_report(&storage, std::slice::from_ref(&record))
        .await
        .expect("rewrite");
    assert_eq!(rewrite.written, 0);
    assert!(rewrite.recipients.is_empty());
}

#[tokio::test]
async fn reporting_dedupes_recipients() {
    let (_dir, storage) = temp_storage();
    let mut second = make_record();
    second.created_at_ms += 1;
    let first = make_record();
    assert_eq!(first.recipient, second.recipient);

    let outcome = upsert_with_report(&storage, &[first.clone(), second])
        .await
        .expect("write");
    assert_eq!(outcome.written, 2);
    assert_eq!(outcome.recipients, vec![first.recipient]);
}

#[tokio::test]
async fn duplicate_preserves_read() {
    let (_dir, storage) = temp_storage();
    let record = make_record();
    assert_eq!(
        upsert_inbox_records(&storage, std::slice::from_ref(&record)).await,
        Ok(1)
    );

    let mut read_marked = record.clone();
    read_marked.read_at_ms = Some(5);
    let (key_space, key, value) = inbox_update_entry(&read_marked).expect("update entry");
    match storage
        .send_storage_effect(StorageEffect::Write {
            key_space,
            key,
            value,
            txn_id: None,
        })
        .await
    {
        Event::Storage(StorageEvent::WriteResult { .. }) => {}
        other => panic!("unexpected write event: {other:?}"),
    }

    assert_eq!(
        upsert_inbox_records(&storage, std::slice::from_ref(&record)).await,
        Ok(0)
    );

    let stored = read_primary(&storage, &record).await.expect("primary row");
    assert_eq!(
        NotificationRecord::from_bytes(&stored)
            .expect("decodes")
            .read_at_ms,
        Some(5)
    );
}

#[tokio::test]
async fn transient_cap_exact() {
    let (_dir, storage) = temp_storage();
    let records: Vec<_> = (0..TRANSIENT_USER_CAP)
        .map(|_| transient_record())
        .collect();

    assert_eq!(
        upsert_inbox_records(&storage, &records).await,
        Ok(TRANSIENT_USER_CAP)
    );
    assert_eq!(
        count_keyspace(&storage, NOTIFICATION_INBOX_KEYSPACE).await,
        TRANSIENT_USER_CAP
    );
}

/// New notices take the place of the oldest read watch notice, then of the oldest unread one. A
/// direct notice stays although it is the oldest of all.
#[tokio::test]
async fn read_notices_first() {
    let (_dir, storage) = temp_storage();
    let recipient = user(1, 2);
    let mut old = full_inbox(recipient);
    old[1].read_at_ms = Some(9_000);
    old[2].read_at_ms = Some(9_000);
    seed(&storage, &old).await;
    let direct = record(recipient, NotificationClass::Direct, 1);
    seed(&storage, std::slice::from_ref(&direct)).await;

    for gone in [&old[1], &old[2], &old[0]] {
        let new = record(recipient, NotificationClass::Transient, 5_000);
        assert_eq!(
            upsert_inbox_records(&storage, std::slice::from_ref(&new)).await,
            Ok(1)
        );
        assert!(read_primary(&storage, &new).await.is_some());
        assert_eq!(read_primary(&storage, gone).await, None);
        for space in [NOTIFICATION_INBOX_KEYSPACE, PRUNE_INDEX_KEYSPACE] {
            assert_eq!(
                count_keyspace(&storage, space).await,
                TRANSIENT_USER_CAP + 1
            );
        }
    }
    assert!(read_primary(&storage, &direct).await.is_some());
}

/// The two unread notices of a full inbox still count beside the new one.
#[tokio::test]
async fn unread_count_kept() {
    let (_dir, storage) = temp_storage();
    let recipient = user(1, 2);
    let mut old = full_inbox(recipient);
    for notice in &mut old[1..TRANSIENT_USER_CAP - 1] {
        notice.read_at_ms = Some(9_000);
    }
    seed(&storage, &old).await;
    let new = record(recipient, NotificationClass::Transient, 5_000);
    assert_eq!(upsert_inbox_records(&storage, &[new]).await, Ok(1));

    let unread = HolderReadOperation::new(recipient, HolderRead::Unread);
    let count = HolderAnswer::Unread {
        count: 3,
        capped: false,
    };
    assert_eq!(drive(unread, &context(&storage)).await, Ok(count));
}

/// Two deliveries to one full inbox at the same moment both arrive.
#[tokio::test]
async fn concurrent_cap_holds() {
    let (_dir, storage) = temp_storage();
    let recipient = user(1, 2);
    seed(&storage, &full_inbox(recipient)).await;

    let new = [5_000, 5_001].map(|at| record(recipient, NotificationClass::Transient, at));
    let context = context(&storage);
    let deliver = |record: &NotificationRecord| {
        let records = vec![record.clone()];
        let build = move || UpsertInboxOperation::new(records.clone());
        drive_retry(build, &context, b"notification-inbox")
    };
    let (first, second) = tokio::join!(deliver(&new[0]), deliver(&new[1]));
    assert_eq!(first.map(|outcome| outcome.written), Ok(1));
    assert_eq!(second.map(|outcome| outcome.written), Ok(1));
    for record in &new {
        assert!(read_primary(&storage, record).await.is_some());
    }
    assert_eq!(
        count_keyspace(&storage, NOTIFICATION_INBOX_KEYSPACE).await,
        TRANSIENT_USER_CAP
    );
}

/// As many unread watch notices as an inbox keeps, the oldest first.
fn full_inbox(recipient: UserId) -> Vec<NotificationRecord> {
    (0..TRANSIENT_USER_CAP as u64)
        .map(|at| record(recipient, NotificationClass::Transient, 1_000 + at))
        .collect()
}
