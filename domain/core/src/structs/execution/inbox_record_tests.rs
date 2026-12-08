//! Tests notification record encoding, inbox, outbox and prune keys, and retention expiry.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::*;
use crate::keyspaces::{NOTIFICATION_INBOX_KEYSPACE, PRUNE_INDEX_KEYSPACE};
use crate::storage_entries::{inbox_delete_entries, inbox_update_entry, inbox_write_entries};

fn make_node_id(seed: u8) -> NodeId {
    let mut seed_bytes = [0u8; 32];
    seed_bytes[0] = seed;
    iroh::SecretKey::from_bytes(&seed_bytes).public()
}

fn user(realm: u8, user_byte: u8) -> UserId {
    UserId::new(Ulid::from_bytes([user_byte; 16]), RealmId([realm; 32]))
}

fn added(actor: u8) -> NotificationKind {
    NotificationKind::AddedToGroup {
        group_id: Ulid::generate(),
        actor_user_id: user(1, actor),
    }
}

#[test]
fn notification_record_schema() {
    let recipient = user(1, 2);
    let notification_id = Ulid::generate();
    let legacy = (
        notification_id,
        recipient,
        NotificationClass::Direct,
        added(3),
        1234,
        None::<u64>,
    );
    let legacy_bytes = postcard::to_allocvec(&legacy).unwrap();
    let decoded =
        NotificationRecord::from_bytes(&legacy_bytes).expect("legacy notification record decodes");
    assert_eq!(decoded.notification_id, notification_id);
    assert_eq!(decoded.recipient, recipient);
    assert_eq!(decoded.watch_authorization, None);
    assert!(NotificationRecord::from_bytes(&[legacy_bytes, vec![2]].concat()).is_err());

    let outbox_id = Ulid::generate();
    let outbox = (outbox_id, legacy);
    let decoded = NotificationOutboxRecord::from_bytes(&postcard::to_allocvec(&outbox).unwrap())
        .expect("legacy notification outbox record decodes");
    assert_eq!(decoded.outbox_id, outbox_id);
    assert_eq!(decoded.record.watch_authorization, None);
}

#[test]
fn notification_record_postcard() {
    let recipient = user(1, 2);
    let metadata_group_id = Ulid::generate();
    let data_group_id = Ulid::generate();
    let data_node_id = make_node_id(8);
    for kind in [
        NotificationKind::BucketRestartLocked {
            bucket: "raw".to_string(),
            node_id: make_node_id(9),
            group_id: Ulid::generate(),
        },
        NotificationKind::BucketRecoveryDegraded {
            bucket: "raw".to_string(),
            node_id: make_node_id(9),
            group_id: Ulid::generate(),
        },
        NotificationKind::BucketKeyPending {
            bucket: "raw".to_string(),
            node_id: make_node_id(9),
            group_id: Ulid::generate(),
            member_user_id: user(1, 4),
        },
        NotificationKind::GroupJoinRequested {
            group_id: Ulid::generate(),
            request_id: Ulid::generate(),
            actor_user_id: user(1, 3),
        },
        NotificationKind::AddedToGroup {
            group_id: Ulid::generate(),
            actor_user_id: user(1, 3),
        },
        NotificationKind::RemovedFromGroup {
            group_id: Ulid::generate(),
            actor_user_id: user(1, 3),
        },
        NotificationKind::GroupMemberAdded {
            group_id: Ulid::generate(),
            member_user_id: user(1, 4),
            actor_user_id: user(1, 3),
        },
        NotificationKind::NodeOnboarded {
            realm_id: RealmId([1; 32]),
            node_id: make_node_id(7),
        },
        NotificationKind::MetadataCreated {
            path: format!("meta/{metadata_group_id}/datasets/project/run-42"),
            group_id: metadata_group_id,
            document_id: Ulid::generate(),
            actor_user_id: user(1, 5),
        },
        NotificationKind::DataUploaded {
            path: crate::structs::execution::notification_watch::watch_resource_path(
                data_group_id,
                data_node_id,
                "bucket",
                "key",
            ),
            group_id: data_group_id,
            node_id: data_node_id,
            bucket: "bucket".to_string(),
            key: "key".to_string(),
            size_bytes: 4096,
            actor_user_id: user(1, 6),
        },
        NotificationKind::SyncCompleted {
            path: crate::structs::execution::notification_watch::watch_resource_path(
                data_group_id,
                data_node_id,
                "bucket",
                "prefix/",
            ),
            group_id: data_group_id,
            node_id: data_node_id,
            bucket: "bucket".to_string(),
            relationship_id: Ulid::generate(),
            versions_synced: 3,
            actor_user_id: user(1, 6),
        },
        NotificationKind::SyncFailed {
            path: crate::structs::execution::notification_watch::watch_resource_path(
                data_group_id,
                data_node_id,
                "bucket",
                "prefix/",
            ),
            group_id: data_group_id,
            node_id: data_node_id,
            bucket: "bucket".to_string(),
            relationship_id: Ulid::generate(),
            error: "quota".to_string(),
            actor_user_id: user(1, 6),
        },
        NotificationKind::AutomationNotice {
            group_id: data_group_id,
            automation_id: Ulid::generate(),
            firing_id: Ulid::generate(),
            stage: "notify".to_string(),
            message: "Run succeeded".to_string(),
            run_link: "/compute/automation-runs/01K".to_string(),
        },
    ] {
        let record = NotificationRecord::new(
            ulid::Ulid::generate(),
            recipient,
            NotificationClass::Direct,
            kind,
            1234,
        );
        let bytes = record.to_bytes().unwrap();
        assert_eq!(NotificationRecord::from_bytes(&bytes).unwrap(), record);
    }
}

#[test]
fn inbox_keys_recipient() {
    let r = user(1, 2);
    let id = Ulid::generate();
    assert!(notification_inbox_key(r, 2000, id) < notification_inbox_key(r, 1000, id));

    let id_a = Ulid::from_bytes([0u8; 16]);
    let id_b = Ulid::from_bytes([1u8; 16]);
    let ka = notification_inbox_key(r, 1000, id_a);
    let kb = notification_inbox_key(r, 1000, id_b);
    assert_ne!(ka, kb);
    assert!(ka < kb);
}

#[test]
fn inbox_key_prefixed() {
    let a = user(1, 2);
    let b = user(1, 3);
    let id = Ulid::generate();
    let ka = notification_inbox_key(a, 1000, id);
    let kb = notification_inbox_key(b, 1000, id);
    assert_ne!(&ka[..48], &kb[..48]);
    assert_eq!(&ka[..48], notification_inbox_prefix(a).as_ref());
    assert!(!ka.starts_with(notification_inbox_prefix(b).as_ref()));
}

#[test]
fn inbox_key_parser() {
    let r = user(5, 9);
    let ts = 1_700_000_000_000u64;
    let id = Ulid::generate();
    let key = notification_inbox_key(r, ts, id);
    assert_eq!(parse_inbox_key(&key).unwrap(), (r, ts, id));
    assert!(matches!(
        parse_inbox_key(&key[..71]),
        Err(ConversionError::InvalidLength(_))
    ));
    let mut long = key.to_vec();
    long.push(0);
    assert!(matches!(
        parse_inbox_key(&long),
        Err(ConversionError::InvalidLength(_))
    ));
}

#[test]
fn prune_index_expiry() {
    let r = user(1, 2);
    let t = 1_000_000u64;
    let transient = NotificationRecord::new(
        ulid::Ulid::generate(),
        r,
        NotificationClass::Transient,
        added(3),
        t,
    );
    let direct = NotificationRecord::new(
        ulid::Ulid::generate(),
        r,
        NotificationClass::Direct,
        added(3),
        t,
    );
    let kt = notification_prune_key(&transient);
    let kd = notification_prune_key(&direct);
    assert!(kt < kd);
    assert_eq!(
        parse_prune_key(&kt).unwrap(),
        (transient.expires_at_ms(), r, transient.notification_id)
    );
}

#[test]
fn outbox_keys_ulid() {
    assert!(
        notification_outbox_key(Ulid::from_parts(1, 0))
            < notification_outbox_key(Ulid::from_parts(2, 0))
    );
}

#[test]
fn cursor_is_suffix() {
    let r = user(1, 2);
    let ts = 42u64;
    let id = Ulid::generate();
    let cursor = notification_inbox_cursor(ts, id);
    assert_eq!(cursor.len(), 24);
    assert_eq!(
        cursor.as_slice(),
        &notification_inbox_key(r, ts, id)[48..72]
    );
}

#[test]
fn write_entries_index() {
    let r = user(1, 2);
    let record = NotificationRecord::new(
        ulid::Ulid::generate(),
        r,
        NotificationClass::Direct,
        added(3),
        1000,
    );

    let writes = inbox_write_entries(&record).unwrap();
    assert_eq!(writes.len(), 2);
    assert_eq!(writes[0].0, NOTIFICATION_INBOX_KEYSPACE);
    assert_eq!(
        writes[0].1,
        notification_inbox_key(r, record.created_at_ms, record.notification_id)
    );
    assert_eq!(writes[1].0, PRUNE_INDEX_KEYSPACE);
    assert_eq!(writes[1].1, notification_prune_key(&record));
    assert!(writes[1].2.is_empty());

    let deletes = inbox_delete_entries(&record);
    assert_eq!(deletes.len(), 2);
    assert_eq!(deletes[0].0, NOTIFICATION_INBOX_KEYSPACE);
    assert_eq!(
        deletes[0].1,
        notification_inbox_key(r, record.created_at_ms, record.notification_id)
    );
    assert_eq!(deletes[1].0, PRUNE_INDEX_KEYSPACE);
    assert_eq!(deletes[1].1, notification_prune_key(&record));

    let update = inbox_update_entry(&record).unwrap();
    assert_eq!(update.0, NOTIFICATION_INBOX_KEYSPACE);
    assert_eq!(
        update.1,
        notification_inbox_key(r, record.created_at_ms, record.notification_id)
    );
}

#[test]
fn expires_at_saturates() {
    let record = NotificationRecord::new(
        ulid::Ulid::generate(),
        user(1, 2),
        NotificationClass::Direct,
        NotificationKind::NodeOnboarded {
            realm_id: RealmId([1; 32]),
            node_id: make_node_id(1),
        },
        u64::MAX,
    );
    assert_eq!(record.expires_at_ms(), u64::MAX);
}

#[test]
fn kind_categories_stable() {
    let added = NotificationKind::AddedToGroup {
        group_id: Ulid::generate(),
        actor_user_id: user(1, 3),
    };
    let removed = NotificationKind::RemovedFromGroup {
        group_id: Ulid::generate(),
        actor_user_id: user(1, 3),
    };
    let member = NotificationKind::GroupMemberAdded {
        group_id: Ulid::generate(),
        member_user_id: user(1, 4),
        actor_user_id: user(1, 3),
    };
    let onboarded = NotificationKind::NodeOnboarded {
        realm_id: RealmId([1; 32]),
        node_id: make_node_id(1),
    };
    let metadata_group_id = Ulid::generate();
    let metadata_created = NotificationKind::MetadataCreated {
        path: format!("meta/{metadata_group_id}/datasets/project/run-42"),
        group_id: metadata_group_id,
        document_id: Ulid::generate(),
        actor_user_id: user(1, 5),
    };
    let data_group_id = Ulid::generate();
    let data_node_id = make_node_id(2);
    let data_uploaded = NotificationKind::DataUploaded {
        path: crate::structs::execution::notification_watch::watch_resource_path(
            data_group_id,
            data_node_id,
            "bucket",
            "key",
        ),
        group_id: data_group_id,
        node_id: data_node_id,
        bucket: "bucket".to_string(),
        key: "key".to_string(),
        size_bytes: 1,
        actor_user_id: user(1, 6),
    };
    let sync_completed = NotificationKind::SyncCompleted {
        path: crate::structs::execution::notification_watch::watch_resource_path(
            data_group_id,
            data_node_id,
            "bucket",
            "",
        ),
        group_id: data_group_id,
        node_id: data_node_id,
        bucket: "bucket".to_string(),
        relationship_id: Ulid::generate(),
        versions_synced: 2,
        actor_user_id: user(1, 6),
    };
    let sync_failed = NotificationKind::SyncFailed {
        path: crate::structs::execution::notification_watch::watch_resource_path(
            data_group_id,
            data_node_id,
            "bucket",
            "",
        ),
        group_id: data_group_id,
        node_id: data_node_id,
        bucket: "bucket".to_string(),
        relationship_id: Ulid::generate(),
        error: "quota".to_string(),
        actor_user_id: user(1, 6),
    };
    assert_eq!(added.category(), "group.membership");
    assert_eq!(removed.category(), "group.membership");
    assert_eq!(member.category(), "group.membership");
    assert_eq!(onboarded.category(), "node.onboarding");
    assert_eq!(metadata_created.category(), "resource.watch");
    assert_eq!(data_uploaded.category(), "resource.watch");
    assert_eq!(sync_completed.category(), "resource.watch");
    assert_eq!(sync_failed.category(), "resource.watch");
    assert_eq!(added.name(), "added_to_group");
    assert_eq!(removed.name(), "removed_from_group");
    assert_eq!(member.name(), "group_member_added");
    assert_eq!(onboarded.name(), "node_onboarded");
    assert_eq!(metadata_created.name(), "metadata_created");
    assert_eq!(data_uploaded.name(), "data_uploaded");
    assert_eq!(sync_completed.name(), "sync_completed");
    assert_eq!(sync_failed.name(), "sync_failed");
}

#[test]
fn deletion_purges_notices() {
    let (recipient, node_id, group_id) = (user(1, 2), make_node_id(3), Ulid::generate());
    let upload = |bucket: &str, node_id| NotificationKind::ShareUpload {
        share_id: Ulid::generate(),
        node_id,
        group_id,
        bucket: bucket.to_string(),
        key: "key".to_string(),
        size_bytes: 1,
    };
    let deleted = NotificationRecord::new(
        ulid::Ulid::generate(),
        recipient,
        NotificationClass::Direct,
        NotificationKind::BucketDeleted {
            bucket: "raw".to_string(),
            node_id,
            group_id,
        },
        100,
    );
    let notice = |recipient, kind, at| {
        NotificationRecord::new(
            ulid::Ulid::generate(),
            recipient,
            NotificationClass::Direct,
            kind,
            at,
        )
    };
    assert!(deleted.purges(&notice(recipient, upload("raw", node_id), 100)));
    // Later notices belong to a new bucket of the name; others name another bucket or user.
    assert!(!deleted.purges(&notice(recipient, upload("raw", node_id), 101)));
    assert!(!deleted.purges(&notice(recipient, upload("other", node_id), 50)));
    assert!(!deleted.purges(&notice(recipient, upload("raw", make_node_id(4)), 50)));
    assert!(!deleted.purges(&notice(user(1, 9), upload("raw", node_id), 50)));
    assert!(!deleted.purges(&notice(recipient, added(3), 50)));
    let upload = notice(recipient, upload("raw", node_id), 50);
    assert!(!upload.purges(&upload.clone()));
}
