//! Removes one document sync topic from a stopped node, so the node can join the realm's topic
//! again after it stored an incompatible genesis.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::node_layout::{open_stopped, refuse_newer, stored_layout};
use super::topic_rows::{self, InfoRows};
use crate::error::CliError;
use crate::explorer::ExplorerError;
use aruna_core::document::DocumentOutboxEvent;
use aruna_core::keyspaces::{
    APPLIED_OPS_KEYSPACE, QUARANTINE_USAGE_KEYSPACE, SYNC_OUTBOX_KEYSPACE, SYNC_QUARANTINE_KEYSPACE,
};
use aruna_core::structs::sync_quarantine::QUARANTINE_USAGE_KEY;
use commonstorage::{Durability, KeyspaceOptions, OpenOptions};
use irokle::{Storage, TopicId};
use serde::Serialize;

#[derive(Debug, Serialize)]
pub struct PurgeOutput {
    database_path: String,
    topic_id: String,
    applied: bool,
    cursors: usize,
    quarantine: usize,
    outbox: usize,
    /// Topic ops and fan-out cursors deleted; zero on a dry run.
    ops_deleted: usize,
    fanout_deleted: usize,
}

pub async fn purge_topic(
    database_path: String,
    topic_id: String,
    apply: bool,
) -> Result<(), CliError> {
    let output =
        tokio::task::spawn_blocking(move || purge_output(&database_path, &topic_id, apply))
            .await
            .map_err(std::io::Error::other)??;

    println!("{}", serde_json::to_string_pretty(&output)?);
    Ok(())
}

fn purge_output(
    database_path: &str,
    topic_id: &str,
    apply: bool,
) -> Result<PurgeOutput, ExplorerError> {
    let topic = topic_id
        .parse::<TopicId>()
        .map_err(|error| ExplorerError::Refused(format!("topic id: {error}")))?;
    // Opening takes the store lock, so this refuses while the node runs.
    let options = OpenOptions::new().cache_bytes(topic_rows::PURGE_CACHE);
    let db = open_stopped(database_path, options)?;
    refuse_newer(stored_layout(&db)?)?;
    let sync = topic_rows::open_sync(&db)?;
    let realm_id = topic_rows::node_realm(&db)?
        .ok_or_else(|| ExplorerError::Refused("node has no realm".to_string()))?;
    let held = match &sync {
        Some(sync) => sync.topic_state(&topic)?.is_some(),
        None => false,
    };
    let applied = db.keyspace(APPLIED_OPS_KEYSPACE, KeyspaceOptions::default())?;
    let quarantine = db.keyspace(SYNC_QUARANTINE_KEYSPACE, KeyspaceOptions::default())?;
    let usage = db.keyspace(QUARANTINE_USAGE_KEYSPACE, KeyspaceOptions::default())?;
    let outbox = db.keyspace(SYNC_OUTBOX_KEYSPACE, KeyspaceOptions::default())?;
    let rows = InfoRows {
        applied: &applied,
        quarantine: &quarantine,
        usage: &usage,
        outbox: &outbox,
    };
    let mut unsent = Vec::new();
    let cleanup = topic_rows::topic_rows(&db, &[topic], rows, |record| {
        let queued = record.target.sync_topic_id(realm_id, &record.placement) == topic;
        if let DocumentOutboxEvent::AdminOperation { event, .. } = &record.event
            && queued
        {
            unsent.push(event.event_id.to_string());
        }
        queued
    })?;
    // Other nodes would let every later change of this node wait for the missing one.
    if !unsent.is_empty() {
        return Err(ExplorerError::Refused(format!(
            "topic {topic} holds admin events that were not sent yet: {}; start the node and let it send them first",
            unsent.join(", ")
        )));
    }
    // A run that removed the topic before its rows were durable repeats to remove the rows.
    let rows_left =
        !(cleanup.cursors.is_empty() && cleanup.quarantine.is_empty() && cleanup.outbox.is_empty());
    if !held && !rows_left {
        return Err(ExplorerError::Refused(format!("topic {topic} not found")));
    }
    let mut output = PurgeOutput {
        database_path: database_path.to_string(),
        topic_id: topic.to_string(),
        applied: apply,
        cursors: cleanup.cursors.len(),
        quarantine: cleanup.quarantine.len(),
        outbox: cleanup.outbox.len(),
        ops_deleted: 0,
        fanout_deleted: 0,
    };
    if !apply {
        return Ok(output);
    }
    let mut batch = db.batch().durability(Durability::SyncAll);
    for (keyspace, keys) in [
        (&applied, &cleanup.cursors),
        (&quarantine, &cleanup.quarantine),
        (&outbox, &cleanup.outbox),
    ] {
        for key in keys {
            batch.remove(keyspace, key.clone());
        }
    }
    if let Some(value) = &cleanup.usage {
        batch.insert(&usage, QUARANTINE_USAGE_KEY, value.clone());
    }
    batch.commit()?;
    // The node rows go first and durably, so an interrupted purge still finds the topic.
    if let Some(sync) = sync.filter(|_| held) {
        (output.ops_deleted, output.fanout_deleted) =
            topic_rows::purge_topics(&sync, &cleanup.topics)?;
    }
    Ok(output)
}

#[cfg(test)]
mod tests {
    use super::super::tests::{node_state, read, write};
    use super::super::topic_rows::tests::{genesis, node, outbox};
    use super::*;
    use crate::tests::fixtures::{open_database, open_sync};
    use aruna_core::admin_documents::{AdminDocumentOperation, AdminDocumentTarget};
    use aruna_core::document::DocumentTarget;
    use aruna_core::keyspaces::NODE_STATE_KEYSPACE;
    use aruna_core::reducer::AdminDocumentState;
    use aruna_core::structs::identity::auth::Actor;
    use aruna_core::structs::identity::node_layout::{LAYOUT_NUMBER, LAYOUT_ROW, encode_layout};
    use aruna_core::structs::identity::realm::{RealmId, RealmNodeKind};
    use aruna_core::structs::placement::record::PlacementRef;
    use aruna_core::structs::sync_quarantine::SyncQuarantineUsage;
    use aruna_core::user::id::UserId;
    use aruna_ops_identity::sync::outbox::record::new_identified_record;
    use tempfile::tempdir;
    use ulid::Ulid;

    const REALM: RealmId = RealmId([3u8; 32]);

    struct Store {
        _temp: tempfile::TempDir,
        path: std::path::PathBuf,
        purged: TopicId,
        kept: TopicId,
    }

    /// A node with two topics, each with an applied cursor and a queued outbox row.
    fn two_topics() -> Store {
        let temp = tempdir().unwrap();
        let path = temp.path().join("db");
        node_state(&path);
        let usage = DocumentTarget::NodeUsage {
            realm_id: REALM,
            node_id: node(1),
            group_id: None,
        };
        let info = DocumentTarget::NodeInfo {
            realm_id: REALM,
            node_id: node(1),
        };
        let purged = usage.sync_topic_id(REALM, &PlacementRef::NIL);
        let kept = info.sync_topic_id(REALM, &PlacementRef::NIL);
        {
            let storage = open_sync(&open_database(&path));
            genesis(&storage, purged);
            genesis(&storage, kept);
        }
        write(
            &path,
            SYNC_OUTBOX_KEYSPACE,
            vec![
                (b"usage".as_slice(), outbox(usage)),
                (b"info".as_slice(), outbox(info)),
            ],
        );
        let (gone, stay) = (
            topic_rows::cursor_key(&purged),
            topic_rows::cursor_key(&kept),
        );
        write(
            &path,
            APPLIED_OPS_KEYSPACE,
            vec![
                (gone.as_slice(), b"cursor".to_vec()),
                (stay.as_slice(), b"cursor".to_vec()),
            ],
        );
        Store {
            _temp: temp,
            path,
            purged,
            kept,
        }
    }

    fn run(store: &Store, topic_id: &str, apply: bool) -> Result<PurgeOutput, ExplorerError> {
        purge_output(store.path.to_str().unwrap(), topic_id, apply)
    }

    fn topic_exists(store: &Store, topic_id: &TopicId) -> bool {
        let storage = open_sync(&open_database(&store.path));
        storage.topic_state(topic_id).unwrap().is_some()
    }

    #[test]
    fn removes_one_topic() {
        let store = two_topics();
        let gone = [store.purged.as_bytes().as_slice(), b"actor"].concat();
        let stay = [store.kept.as_bytes().as_slice(), b"actor"].concat();
        write(
            &store.path,
            SYNC_QUARANTINE_KEYSPACE,
            vec![
                (gone.as_slice(), vec![0; 10]),
                (stay.as_slice(), vec![0; 6]),
            ],
        );
        let total = SyncQuarantineUsage {
            records: 2,
            bytes: 16,
        };
        write(
            &store.path,
            QUARANTINE_USAGE_KEYSPACE,
            vec![(QUARANTINE_USAGE_KEY, total.to_bytes().unwrap())],
        );
        let fanout = "sync/document-sync-fanout";
        let cursor = topic_rows::cursor_key(&store.purged);
        write(
            &store.path,
            fanout,
            vec![(cursor.as_slice(), b"cursor".to_vec())],
        );
        let marks = "sync/document-sync-published";
        let topics = [&store.purged, &store.kept];
        let rows = topics.map(|topic| (topic.as_bytes().as_slice(), b"mark".to_vec()));
        write(&store.path, marks, rows.to_vec());

        let output = run(&store, &store.purged.to_string(), true).unwrap();

        assert_eq!((output.cursors, output.outbox), (1, 1));
        assert_eq!((output.quarantine, output.fanout_deleted), (1, 1));
        let quarantined = read(&store.path, SYNC_QUARANTINE_KEYSPACE);
        assert_eq!(quarantined.into_keys().collect::<Vec<_>>(), vec![stay]);
        let usage_row = &read(&store.path, QUARANTINE_USAGE_KEYSPACE)[QUARANTINE_USAGE_KEY];
        let left = SyncQuarantineUsage::from_bytes(usage_row).unwrap();
        assert_eq!((left.records, left.bytes), (1, 6));
        assert!(read(&store.path, fanout).is_empty());
        let left = read(&store.path, marks).into_keys().collect::<Vec<_>>();
        assert_eq!(left, vec![store.kept.as_bytes().to_vec()]);
        assert_eq!(output.ops_deleted, 1);
        assert!(!topic_exists(&store, &store.purged));
        assert!(topic_exists(&store, &store.kept));
        let outbox_rows = read(&store.path, SYNC_OUTBOX_KEYSPACE);
        assert_eq!(
            outbox_rows.into_keys().collect::<Vec<_>>(),
            vec![b"info".to_vec()]
        );
        let cursors = read(&store.path, APPLIED_OPS_KEYSPACE);
        assert_eq!(
            cursors.into_keys().collect::<Vec<_>>(),
            vec![topic_rows::cursor_key(&store.kept)]
        );
    }

    #[test]
    fn dry_run_unchanged() {
        let store = two_topics();

        let output = run(&store, &store.purged.to_string(), false).unwrap();

        assert_eq!(
            (output.cursors, output.outbox, output.ops_deleted),
            (1, 1, 0)
        );
        assert!(topic_exists(&store, &store.purged));
        assert_eq!(read(&store.path, SYNC_OUTBOX_KEYSPACE).len(), 2);
        assert_eq!(read(&store.path, APPLIED_OPS_KEYSPACE).len(), 2);
    }

    // The realm config is never sent again when its unsent event goes, and later ones name it.
    #[test]
    fn keeps_unsent_events() {
        let store = two_topics();
        let config = DocumentTarget::RealmConfig { realm_id: REALM };
        let topic = config.sync_topic_id(REALM, &PlacementRef::NIL);
        let actor = Actor {
            node_id: node(1),
            user_id: UserId::nil(REALM),
            realm_id: REALM,
        };
        let mut state =
            AdminDocumentState::new(AdminDocumentTarget::RealmConfig { realm_id: REALM });
        let op = AdminDocumentOperation::ConfigNodeEnsured {
            node_id: node(1),
            kind: RealmNodeKind::Management,
        };
        let event = state
            .apply_operation(&actor, op, Ulid::from_parts(7, 7))
            .unwrap();
        let record = new_identified_record(
            Ulid::from_parts(8, 8),
            node(1),
            config,
            Vec::new(),
            DocumentOutboxEvent::admin(event),
            PlacementRef::NIL,
            false,
        );
        let row = postcard::to_allocvec(&record).unwrap();
        write(
            &store.path,
            SYNC_OUTBOX_KEYSPACE,
            vec![(b"config".as_slice(), row)],
        );

        for apply in [false, true] {
            let error = run(&store, &topic.to_string(), apply).unwrap_err();
            let ExplorerError::Refused(reason) = error else {
                panic!("not refused: {error}");
            };
            assert!(
                reason.contains(&Ulid::from_parts(7, 7).to_string()),
                "{reason}"
            );
        }
        assert_eq!(read(&store.path, SYNC_OUTBOX_KEYSPACE).len(), 3);
    }

    #[test]
    fn refuses_missing_topic() {
        let store = two_topics();
        let missing = TopicId::hash(b"missing").to_string();

        let error = run(&store, &missing, true).unwrap_err();

        assert!(matches!(error, ExplorerError::Refused(_)));
        assert!(topic_exists(&store, &store.purged));
        assert_eq!(read(&store.path, SYNC_OUTBOX_KEYSPACE).len(), 2);
    }

    #[test]
    fn retry_removes_rows() {
        // A crash after the topic went but before its rows were durable leaves only the rows.
        let store = two_topics();
        let sync = open_sync(&open_database(&store.path));
        topic_rows::purge_topics(&sync, &[store.purged]).unwrap();
        drop(sync);

        let output = run(&store, &store.purged.to_string(), true).unwrap();

        assert_eq!(
            (output.cursors, output.outbox, output.ops_deleted),
            (1, 1, 0)
        );
        assert_eq!(read(&store.path, SYNC_OUTBOX_KEYSPACE).len(), 1);
        assert_eq!(read(&store.path, APPLIED_OPS_KEYSPACE).len(), 1);
        assert!(topic_exists(&store, &store.kept));
    }

    #[test]
    fn refuses_newer_layout() {
        // Rows of a newer release are not this release's to delete.
        let store = two_topics();
        let newer = encode_layout(LAYOUT_NUMBER + 1).to_vec();
        write(&store.path, NODE_STATE_KEYSPACE, vec![(LAYOUT_ROW, newer)]);

        let error = run(&store, &store.purged.to_string(), true).unwrap_err();

        assert!(matches!(error, ExplorerError::Refused(_)));
        assert_eq!(read(&store.path, APPLIED_OPS_KEYSPACE).len(), 2);
        assert!(topic_exists(&store, &store.purged));
    }

    #[test]
    fn refuses_running_node() {
        let store = two_topics();
        let running = open_database(&store.path);

        let error = run(&store, &store.purged.to_string(), true).unwrap_err();
        drop(running);

        assert!(matches!(error, ExplorerError::InUse(_)), "{error}");
        assert!(topic_exists(&store, &store.purged));
    }
}
