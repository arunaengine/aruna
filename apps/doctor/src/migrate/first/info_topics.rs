//! Deletes the old heartbeat-carrying node info topics with their sync cursors, quarantine rows and
//! queued publishes. Each node publishes its info again on start, into a fresh `/node-info` topic.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::old_types::DocumentOutboxRecord;
use crate::explorer::ExplorerError;
use crate::repair::topic_rows::{InfoCleanup, InfoRows, node_realm, topic_rows};
use aruna_core::document::DocumentTarget;
use aruna_core::id::TopicId as DocumentTopic;
use aruna_core::structs::identity::realm::RealmId;
use commonstorage::Database;
use irokle::TopicId;

/// The current `/node-info` topic, which has the id of the first one, and `/node-info-v2`.
fn info_topics(realm_id: RealmId) -> [TopicId; 2] {
    [
        shared_topic(realm_id, b"/node-info"),
        shared_topic(realm_id, b"/node-info-v2"),
    ]
}

/// The realm-shared topic derivation of `DocumentTarget::sync_topic_id`.
fn shared_topic(realm_id: RealmId, suffix: &[u8]) -> TopicId {
    let mut bytes = b"aruna-document-topic-v1".to_vec();
    bytes.extend_from_slice(&DocumentTopic::realm(realm_id).to_bytes());
    bytes.extend_from_slice(suffix);
    TopicId::hash(bytes)
}

/// The rows of both topics. Empty when the node no longer holds `/node-info-v2`, so a repeated
/// migration keeps the new topic.
pub(super) fn info_cleanup(
    db: &Database,
    holds_topic: impl Fn(&TopicId) -> Result<bool, ExplorerError>,
    rows: InfoRows<'_>,
) -> Result<InfoCleanup, ExplorerError> {
    let Some(realm_id) = node_realm(db)? else {
        return Ok(InfoCleanup::default());
    };
    let topics = info_topics(realm_id);
    if !holds_topic(&topics[1])? {
        return Ok(InfoCleanup::default());
    }
    topic_rows(db, &topics, rows, |value| {
        let record = postcard::from_bytes::<DocumentOutboxRecord>(value);
        record.is_ok_and(|record| matches!(record.target, DocumentTarget::NodeInfo { .. }))
    })
}

#[cfg(test)]
pub(super) mod tests {
    use super::super::tests::{node_state, read, write};
    use super::super::{migrate_output, run_steps};
    use super::*;
    use crate::repair::topic_rows::cursor_key;
    use crate::repair::topic_rows::tests::outbox;
    use aruna_core::keyspaces::{
        APPLIED_OPS_KEYSPACE, QUARANTINE_USAGE_KEYSPACE, SYNC_OUTBOX_KEYSPACE,
        SYNC_QUARANTINE_KEYSPACE,
    };
    use aruna_core::structs::placement::record::PlacementRef;
    use aruna_core::structs::sync_quarantine::{QUARANTINE_USAGE_KEY, SyncQuarantineUsage};
    use tempfile::tempdir;
    use ulid::Ulid;

    const REALM: RealmId = RealmId([3u8; 32]);

    pub(in crate::migrate) fn node(seed: u8) -> aruna_core::id::NodeId {
        iroh::SecretKey::from_bytes(&[seed; 32]).public()
    }

    #[test]
    fn topic_matches_target() {
        let target = DocumentTarget::NodeInfo {
            realm_id: REALM,
            node_id: node(2),
        };
        assert_eq!(
            info_topics(REALM)[0],
            target.sync_topic_id(REALM, &PlacementRef::NIL)
        );
    }

    /// The cursors, quarantine rows and queued publishes of both node info topics go, while those
    /// of other topics stay. A node without the former topic keeps them all.
    #[test]
    fn deletes_info_topics() {
        let temp = tempdir().unwrap();
        let path = temp.path().join("db");
        node_state(&path);
        let [current, former] = info_topics(REALM);
        let other = shared_topic(REALM, b"/node-usage");
        let info = DocumentTarget::NodeInfo {
            realm_id: REALM,
            node_id: node(1),
        };
        let usage = DocumentTarget::NodeUsage {
            realm_id: REALM,
            node_id: node(1),
            group_id: None,
        };
        write(
            &path,
            SYNC_OUTBOX_KEYSPACE,
            vec![
                (b"info".as_slice(), outbox(info)),
                (b"usage".as_slice(), outbox(usage)),
            ],
        );
        let quarantined = [former.as_bytes().as_slice(), b"actor"].concat();
        let kept = [other.as_bytes().as_slice(), b"actor"].concat();
        write(
            &path,
            SYNC_QUARANTINE_KEYSPACE,
            vec![
                (quarantined.as_slice(), vec![0; 10]),
                (kept.as_slice(), vec![0; 6]),
            ],
        );
        let total = SyncQuarantineUsage {
            records: 2,
            bytes: 16,
        };
        write(
            &path,
            QUARANTINE_USAGE_KEYSPACE,
            vec![(QUARANTINE_USAGE_KEY, total.to_bytes().unwrap())],
        );
        let cursor = cursor_key(&current);
        write(
            &path,
            APPLIED_OPS_KEYSPACE,
            vec![(cursor.as_slice(), b"cursor".to_vec())],
        );

        let keeps = migrate_output(path.to_str().unwrap()).unwrap();
        assert_eq!(
            (keeps.info_cursors_deleted, keeps.info_outbox_deleted),
            (0, 0)
        );
        assert!(keeps.info_topics.is_empty());

        let output = run_steps(&path, |topic| Ok(*topic == former), true).unwrap();

        assert_eq!(output.info_topics, [current, former]);
        assert_eq!(output.info_cursors_deleted, 1);
        assert_eq!(
            (output.info_outbox_deleted, output.info_quarantine_deleted),
            (1, 1)
        );
        let outbox_rows = read(&path, SYNC_OUTBOX_KEYSPACE);
        assert_eq!(
            outbox_rows.into_keys().collect::<Vec<_>>(),
            vec![b"usage".to_vec()]
        );
        let quarantine_rows = read(&path, SYNC_QUARANTINE_KEYSPACE);
        assert_eq!(quarantine_rows.into_keys().collect::<Vec<_>>(), vec![kept]);
        let usage_row = &read(&path, QUARANTINE_USAGE_KEYSPACE)[QUARANTINE_USAGE_KEY];
        let left = SyncQuarantineUsage::from_bytes(usage_row).unwrap();
        assert_eq!((left.records, left.bytes), (1, 6));
        assert!(read(&path, APPLIED_OPS_KEYSPACE).is_empty());
    }
}
