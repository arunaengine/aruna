//! Tests watch subscription keys, event masks, resource paths and interest digest encoding.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::*;
use crate::keyspaces::WATCH_SUBSCRIPTIONS_KEYSPACE;
use crate::storage_entries::{watch_delete_entry, watch_write_entry};
use crate::structs::identity::realm::RealmId;

fn user(realm: u8, user_byte: u8) -> UserId {
    UserId::new(Ulid::from_bytes([user_byte; 16]), RealmId([realm; 32]))
}

fn subscription(owner: UserId) -> WatchSubscription {
    WatchSubscription::new(
        ulid::Ulid::generate(),
        owner,
        "/bucket/prefix".to_string(),
        WatchEventMask::from_kinds([WatchEventKind::MetadataCreated]),
        1_700_000_000_000,
    )
}

#[test]
fn subscription_roundtrips_postcard() {
    let owner = user(1, 2);
    for mask in [
        WatchEventMask::from_kinds([WatchEventKind::MetadataCreated]),
        WatchEventMask::from_kinds([WatchEventKind::DataUploaded]),
        WatchEventMask::from_kinds([
            WatchEventKind::MetadataCreated,
            WatchEventKind::DataUploaded,
        ]),
        WatchEventMask::from_kinds([WatchEventKind::SyncCompleted, WatchEventKind::SyncFailed]),
    ] {
        let record =
            WatchSubscription::new(ulid::Ulid::generate(), owner, "/data".to_string(), mask, 42);
        let bytes = record.to_bytes().unwrap();
        assert_eq!(WatchSubscription::from_bytes(&bytes).unwrap(), record);
    }
}

#[test]
fn keys_order_owner() {
    let owner = user(1, 2);
    let a = Ulid::from_parts(1, 0);
    let b = Ulid::from_parts(2, 0);
    assert!(watch_subscription_key(owner, a) < watch_subscription_key(owner, b));
}

#[test]
fn keys_are_isolated() {
    let a = user(1, 2);
    let b = user(1, 3);
    let watch_id = Ulid::generate();
    let ka = watch_subscription_key(a, watch_id);
    let kb = watch_subscription_key(b, watch_id);
    assert_ne!(&ka[..48], &kb[..48]);
    assert_eq!(&ka[..48], watch_subscription_prefix(a).as_ref());
    assert!(!ka.starts_with(watch_subscription_prefix(b).as_ref()));
}

#[test]
fn key_roundtrips_parser() {
    let owner = user(5, 9);
    let watch_id = Ulid::generate();
    let key = watch_subscription_key(owner, watch_id);
    assert_eq!(parse_watch_key(&key).unwrap(), (owner, watch_id));
    assert!(matches!(
        parse_watch_key(&key[..63]),
        Err(ConversionError::InvalidLength(_))
    ));
    let mut long = key.to_vec();
    long.push(0);
    assert!(matches!(
        parse_watch_key(&long),
        Err(ConversionError::InvalidLength(_))
    ));
}

#[test]
fn mask_semantics() {
    let mut mask = WatchEventMask::empty();
    assert!(mask.is_empty());
    assert!(!mask.contains(WatchEventKind::MetadataCreated));

    mask.insert(WatchEventKind::DataUploaded);
    assert!(!mask.is_empty());
    assert!(mask.contains(WatchEventKind::DataUploaded));
    assert!(!mask.contains(WatchEventKind::MetadataCreated));
    assert_eq!(mask.bits(), WatchEventMask::DATA_UPLOADED);

    mask.insert(WatchEventKind::MetadataCreated);
    assert_eq!(
        mask.kinds(),
        vec![
            WatchEventKind::MetadataCreated,
            WatchEventKind::DataUploaded
        ]
    );
    assert_eq!(
        mask.bits(),
        WatchEventMask::METADATA_CREATED | WatchEventMask::DATA_UPLOADED
    );
    mask.insert(WatchEventKind::SyncCompleted);
    mask.insert(WatchEventKind::SyncFailed);
    assert_eq!(
        mask.kinds(),
        vec![
            WatchEventKind::MetadataCreated,
            WatchEventKind::DataUploaded,
            WatchEventKind::SyncCompleted,
            WatchEventKind::SyncFailed,
        ]
    );
    assert_eq!(
        mask.bits(),
        WatchEventMask::METADATA_CREATED
            | WatchEventMask::DATA_UPLOADED
            | WatchEventMask::SYNC_COMPLETED
            | WatchEventMask::SYNC_FAILED
    );
}

fn metadata_event(actor: UserId) -> WatchEvent {
    let group_id = Ulid::from_bytes([3u8; 16]);
    WatchEvent {
        event_id: Ulid::from_bytes([9u8; 16]),
        realm_id: RealmId([1u8; 32]),
        kind: WatchEventKind::MetadataCreated,
        path: format!("meta/{group_id}/datasets/project/run-42"),
        actor,
        occurred_at_ms: 1_700_000_000_000,
        detail: WatchEventDetail::MetadataCreated {
            group_id,
            document_id: Ulid::from_bytes([4u8; 16]),
        },
    }
}

#[test]
fn watch_event_postcard() {
    let actor = user(1, 2);
    let metadata = metadata_event(actor);
    assert_eq!(
        WatchEvent::from_bytes(&metadata.to_bytes().unwrap()).unwrap(),
        metadata
    );

    let group_id = Ulid::from_bytes([5u8; 16]);
    let node_id = node(6);
    let uploaded = WatchEvent {
        event_id: Ulid::from_bytes([10u8; 16]),
        realm_id: RealmId([1u8; 32]),
        kind: WatchEventKind::DataUploaded,
        path: watch_resource_path(group_id, node_id, "bucket", "object"),
        actor,
        occurred_at_ms: 42,
        detail: WatchEventDetail::DataUploaded {
            group_id,
            node_id,
            bucket: "bucket".to_string(),
            key: "object".to_string(),
            size_bytes: 8192,
        },
    };
    assert_eq!(
        WatchEvent::from_bytes(&uploaded.to_bytes().unwrap()).unwrap(),
        uploaded
    );

    let completed = WatchEvent {
        event_id: Ulid::from_bytes([11u8; 16]),
        realm_id: RealmId([1u8; 32]),
        kind: WatchEventKind::SyncCompleted,
        path: watch_resource_path(group_id, node_id, "bucket", "prefix/"),
        actor,
        occurred_at_ms: 43,
        detail: WatchEventDetail::SyncCompleted {
            group_id,
            node_id,
            bucket: "bucket".to_string(),
            relationship_id: Ulid::from_bytes([12u8; 16]),
            versions_synced: 3,
        },
    };
    assert_eq!(
        WatchEvent::from_bytes(&completed.to_bytes().unwrap()).unwrap(),
        completed
    );

    let failed = WatchEvent {
        event_id: Ulid::from_bytes([13u8; 16]),
        kind: WatchEventKind::SyncFailed,
        detail: WatchEventDetail::SyncFailed {
            group_id,
            node_id,
            bucket: "bucket".to_string(),
            relationship_id: Ulid::from_bytes([12u8; 16]),
            error: "quota".to_string(),
        },
        ..completed
    };
    assert_eq!(
        WatchEvent::from_bytes(&failed.to_bytes().unwrap()).unwrap(),
        failed
    );
}

#[test]
fn watch_event_kind() {
    let actor = user(1, 2);
    match metadata_event(actor).notification_kind() {
        NotificationKind::MetadataCreated {
            path,
            group_id,
            document_id,
            actor_user_id,
        } => {
            assert_eq!(
                path,
                format!(
                    "meta/{}/datasets/project/run-42",
                    Ulid::from_bytes([3u8; 16])
                )
            );
            assert_eq!(group_id, Ulid::from_bytes([3u8; 16]));
            assert_eq!(document_id, Ulid::from_bytes([4u8; 16]));
            assert_eq!(actor_user_id, actor);
        }
        other => panic!("unexpected kind: {other:?}"),
    }

    let group_id = Ulid::from_bytes([5u8; 16]);
    let node_id = node(6);
    let uploaded = WatchEvent {
        event_id: Ulid::generate(),
        realm_id: RealmId([1u8; 32]),
        kind: WatchEventKind::DataUploaded,
        path: watch_resource_path(group_id, node_id, "bucket", "object"),
        actor,
        occurred_at_ms: 1,
        detail: WatchEventDetail::DataUploaded {
            group_id,
            node_id,
            bucket: "bucket".to_string(),
            key: "object".to_string(),
            size_bytes: 5,
        },
    };
    match uploaded.notification_kind() {
        NotificationKind::DataUploaded {
            path,
            group_id: event_group_id,
            node_id: event_node_id,
            bucket,
            key,
            size_bytes,
            actor_user_id,
        } => {
            assert_eq!(
                path,
                watch_resource_path(group_id, node_id, "bucket", "object")
            );
            assert_eq!(event_group_id, group_id);
            assert_eq!(event_node_id, node_id);
            assert_eq!(bucket, "bucket");
            assert_eq!(key, "object");
            assert_eq!(size_bytes, 5);
            assert_eq!(actor_user_id, actor);
        }
        other => panic!("unexpected kind: {other:?}"),
    }
}

#[test]
fn data_resource_roundtrips() {
    let group_id = Ulid::from_bytes([5u8; 16]);
    let first_node = node(6);
    let second_node = node(7);
    let first = watch_resource_path(group_id, first_node, "bucket", "reports/q3");
    let second = watch_resource_path(group_id, second_node, "bucket", "reports/q3");

    assert_ne!(first, second);
    assert_eq!(
        parse_watch_path(&first),
        Some(DataResourcePath {
            group_id,
            node_id: first_node,
            bucket: "bucket",
            key_prefix: "reports/q3",
        })
    );
}

#[test]
fn matches_bucket_owner() {
    let credential_group = Ulid::from_bytes([4u8; 16]);
    let bucket_group = Ulid::from_bytes([5u8; 16]);
    let node_id = node(6);
    let prefix = watch_resource_path(credential_group, node_id, "bucket", "reports/");
    let event = watch_resource_path(bucket_group, node_id, "bucket", "reports/result.csv");

    assert!(watch_path_matches(
        WatchEventKind::DataUploaded,
        &event,
        &prefix,
    ));
    assert!(!watch_path_matches(
        WatchEventKind::MetadataCreated,
        &event,
        &prefix,
    ));
    assert!(!watch_path_matches(
        WatchEventKind::DataUploaded,
        &watch_resource_path(bucket_group, node(7), "bucket", "reports/result.csv"),
        &prefix,
    ));
}

#[test]
fn watch_notification_watch() {
    let event_id = Ulid::from_bytes([1u8; 16]);
    let watch_id = Ulid::from_bytes([2u8; 16]);
    assert_eq!(
        watch_notification_id(event_id, watch_id),
        watch_notification_id(event_id, watch_id)
    );
    assert_ne!(
        watch_notification_id(event_id, watch_id),
        watch_notification_id(event_id, Ulid::from_bytes([3u8; 16]))
    );
    assert_ne!(
        watch_notification_id(event_id, watch_id),
        watch_notification_id(Ulid::from_bytes([9u8; 16]), watch_id)
    );
}

#[test]
fn watch_authorization_canonical() {
    let mut binding = WatchAuthorizationBinding::default();
    assert!(binding.is_valid());
    binding.token_hash.make_ascii_uppercase();
    assert!(!binding.is_valid());
}

#[test]
fn rejects_binding_scope() {
    let binding = WatchAuthorizationBinding {
        path_restrictions: Some(Vec::new()),
        ..Default::default()
    };
    assert!(!binding.is_valid());
}

#[test]
fn event_kind_stable() {
    assert_eq!(WatchEventKind::MetadataCreated.name(), "metadata_created");
    assert_eq!(WatchEventKind::DataUploaded.name(), "data_uploaded");
    assert_eq!(WatchEventKind::SyncCompleted.name(), "sync_completed");
    assert_eq!(WatchEventKind::SyncFailed.name(), "sync_failed");
    assert_eq!(
        WatchEventKind::from_name("metadata_created"),
        Some(WatchEventKind::MetadataCreated)
    );
    assert_eq!(
        WatchEventKind::from_name("data_uploaded"),
        Some(WatchEventKind::DataUploaded)
    );
    assert_eq!(
        WatchEventKind::from_name("sync_completed"),
        Some(WatchEventKind::SyncCompleted)
    );
    assert_eq!(
        WatchEventKind::from_name("sync_failed"),
        Some(WatchEventKind::SyncFailed)
    );
    assert_eq!(WatchEventKind::from_name("nope"), None);
}

#[test]
fn write_and_keyspace() {
    let owner = user(1, 2);
    let record = subscription(owner);

    let write = watch_write_entry(&record).unwrap();
    assert_eq!(write.0, WATCH_SUBSCRIPTIONS_KEYSPACE);
    assert_eq!(write.1, watch_subscription_key(owner, record.watch_id));
    assert_eq!(WatchSubscription::from_bytes(&write.2).unwrap(), record);

    let delete = watch_delete_entry(owner, record.watch_id);
    assert_eq!(delete.0, WATCH_SUBSCRIPTIONS_KEYSPACE);
    assert_eq!(delete.1, watch_subscription_key(owner, record.watch_id));
}

fn node(seed: u8) -> NodeId {
    iroh::SecretKey::from_bytes(&[seed; 32]).public()
}

#[test]
fn digest_roundtrips_postcard() {
    let digest = WatchInterestDigest {
        node_id: node(3),
        entries: vec![
            WatchInterestEntry {
                path_prefix: "/a".to_string(),
                event_mask: WatchEventMask::from_kinds([WatchEventKind::MetadataCreated]),
            },
            WatchInterestEntry {
                path_prefix: "/b".to_string(),
                event_mask: WatchEventMask::from_kinds([
                    WatchEventKind::MetadataCreated,
                    WatchEventKind::DataUploaded,
                ]),
            },
        ],
    };
    let bytes = digest.to_bytes().unwrap();
    assert_eq!(WatchInterestDigest::from_bytes(&bytes).unwrap(), digest);
}

#[test]
fn digest_dedupes_deterministically() {
    let node_id = node(4);
    let metadata = WatchEventMask::from_kinds([WatchEventKind::MetadataCreated]);
    let data = WatchEventMask::from_kinds([WatchEventKind::DataUploaded]);

    let first = WatchInterestDigest::from_subscriptions(
        node_id,
        [
            ("/z".to_string(), data),
            ("/a".to_string(), metadata),
            ("/a".to_string(), data),
        ],
    );
    // Same subscriptions in a different order must encode identically.
    let second = WatchInterestDigest::from_subscriptions(
        node_id,
        [
            ("/a".to_string(), data),
            ("/z".to_string(), data),
            ("/a".to_string(), metadata),
        ],
    );

    assert_eq!(first, second);
    assert_eq!(first.to_bytes().unwrap(), second.to_bytes().unwrap());
    assert_eq!(
        first.entries,
        vec![
            WatchInterestEntry {
                path_prefix: "/a".to_string(),
                event_mask: metadata.union(data),
            },
            WatchInterestEntry {
                path_prefix: "/z".to_string(),
                event_mask: data,
            },
        ]
    );
}

#[test]
fn interest_keys_node() {
    let realm_id = RealmId([7u8; 32]);
    let node_id = node(9);

    let key = interest_node_key(realm_id, node_id);
    assert!(key.starts_with(WATCH_NODE_PREFIX));
    assert!(key.starts_with(&interest_realm_prefix(realm_id)));
    assert!(key.starts_with(&interest_node_prefix()));
    assert_eq!(interest_realm_id(&key), Some(realm_id));
    assert_eq!(interest_node_id(&key), Some(node_id));

    let dirty = interest_dirty_key(realm_id);
    assert_eq!(dirty_interest_realm(&dirty), Some(realm_id));
    // Marker and digest prefixes never collide.
    assert_eq!(interest_realm_id(&dirty), None);
    assert_eq!(dirty_interest_realm(&key), None);
}

#[test]
fn interest_table_mask() {
    let realm_id = RealmId([1u8; 32]);
    let other_realm = RealmId([2u8; 32]);
    let holder = node(10);
    let mut table = WatchInterestTable::default();
    table.insert(
        realm_id,
        holder,
        vec![WatchInterestEntry {
            path_prefix: "/bucket/".to_string(),
            event_mask: WatchEventMask::from_kinds([WatchEventKind::MetadataCreated]),
        }],
    );

    assert_eq!(
        table.matching_nodes(realm_id, "/bucket/object", WatchEventKind::MetadataCreated),
        vec![holder]
    );
    // Prefix mismatch and mask mismatch both filter the holder out.
    assert!(
        table
            .matching_nodes(realm_id, "/other", WatchEventKind::MetadataCreated)
            .is_empty()
    );
    assert!(
        table
            .matching_nodes(realm_id, "/bucket/object", WatchEventKind::DataUploaded)
            .is_empty()
    );
    // Realm isolation.
    assert!(
        table
            .matching_nodes(
                other_realm,
                "/bucket/object",
                WatchEventKind::MetadataCreated
            )
            .is_empty()
    );

    // An empty entry set drops the holder, and the realm once empty.
    table.insert(realm_id, holder, Vec::new());
    assert!(table.nodes(realm_id).is_none());
    assert!(table.is_empty());
}

#[test]
fn local_registration_retracts() {
    // A creating node knows the holder before the digest replicates back.
    let realm_id = RealmId([1u8; 32]);
    let holder = node(10);
    let watch_id = Ulid::from_bytes([7u8; 16]);
    let mut table = WatchInterestTable::default();
    table.register_local(
        watch_id,
        realm_id,
        holder,
        WatchInterestEntry {
            path_prefix: "s3/bucket/".to_string(),
            event_mask: WatchEventMask::from_kinds([WatchEventKind::DataUploaded]),
        },
    );

    assert!(!table.is_empty());
    assert!(table.nodes(realm_id).is_none());
    assert_eq!(
        table.matching_nodes(realm_id, "s3/bucket/object", WatchEventKind::DataUploaded),
        vec![holder]
    );
    assert!(
        table
            .matching_nodes(
                realm_id,
                "s3/bucket/object",
                WatchEventKind::MetadataCreated
            )
            .is_empty()
    );

    // A durable digest for the same holder does not duplicate the match.
    table.insert(
        realm_id,
        holder,
        vec![WatchInterestEntry {
            path_prefix: "s3/bucket/".to_string(),
            event_mask: WatchEventMask::from_kinds([WatchEventKind::DataUploaded]),
        }],
    );
    assert_eq!(
        table.matching_nodes(realm_id, "s3/bucket/object", WatchEventKind::DataUploaded),
        vec![holder]
    );

    table.retract_local(watch_id);
    table.insert(realm_id, holder, Vec::new());
    assert!(
        table
            .matching_nodes(realm_id, "s3/bucket/object", WatchEventKind::DataUploaded)
            .is_empty()
    );
    assert!(table.is_empty());
}

#[test]
fn unknown_table_clears() {
    let realm_a = RealmId([1u8; 32]);
    let realm_b = RealmId([2u8; 32]);
    let holder = node(10);
    let entry = WatchInterestEntry {
        path_prefix: "bucket/".to_string(),
        event_mask: WatchEventMask::from_kinds([WatchEventKind::DataUploaded]),
    };

    let mut table = WatchInterestTable::unknown();
    assert!(table.is_unknown(realm_a));
    assert!(table.is_unknown(realm_b));
    table.set_realm(realm_a, HashMap::from([(holder, vec![entry.clone()])]));
    assert!(!table.is_unknown(realm_a));
    assert!(table.is_unknown(realm_b));

    table.clear_realm(realm_a);
    assert!(table.is_unknown(realm_a));
    assert!(table.nodes(realm_a).is_none());

    let mut known = WatchInterestTable::default();
    assert!(!known.is_unknown(realm_a));
    known.set_realm(realm_a, HashMap::from([(holder, vec![entry])]));
    known.clear_realm(realm_a);
    assert!(known.is_unknown(realm_a));
    assert!(!known.is_unknown(realm_b));
}
