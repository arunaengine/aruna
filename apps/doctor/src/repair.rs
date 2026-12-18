//! Repairs a stopped node's stores: one graph's sync cursor, the heartbeat floor or one topic.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use crate::explorer::ExplorerError;
use aruna_core::keyspaces::{NODE_STATE_KEY, NODE_STATE_KEYSPACE};
use aruna_core::structs::identity::node_state::PersistedNodeState;
use fjall::{KeyspaceCreateOptions, OptimisticTxDatabase, Readable};

pub(crate) mod cursor_repair;
pub(crate) mod floor_repair;
pub(crate) mod node_layout;
pub(crate) mod topic_purge;
mod topic_rows;

/// The node state, with the realm and the secret the node derives its sealing keys from.
pub(crate) fn node_state(
    db: &OptimisticTxDatabase,
) -> Result<Option<PersistedNodeState>, ExplorerError> {
    let rows = db.keyspace(NODE_STATE_KEYSPACE, KeyspaceCreateOptions::default)?;
    let Some(value) = db.read_tx().get(&rows, NODE_STATE_KEY)? else {
        return Ok(None);
    };
    let state = postcard::from_bytes::<PersistedNodeState>(&value)
        .map_err(|error| decode_error(NODE_STATE_KEYSPACE, NODE_STATE_KEY, error))?;
    Ok(Some(state))
}

fn decode_error(name: &str, key: &[u8], error: impl std::fmt::Display) -> ExplorerError {
    ExplorerError::Decode(format!("{name}/{}: {error}", hex::encode(key)))
}

#[cfg(test)]
mod tests {
    use aruna_core::structs::identity::realm::RealmId;
    use fjall::{KeyspaceCreateOptions, OptimisticTxDatabase, Readable};
    use std::collections::BTreeMap;
    use std::path::Path;

    const REALM: RealmId = RealmId([3u8; 32]);

    pub(super) fn write(path: &Path, keyspace: &str, entries: Vec<(&[u8], Vec<u8>)>) {
        let db = OptimisticTxDatabase::builder(path).open().unwrap();
        let keyspace = db
            .keyspace(keyspace, KeyspaceCreateOptions::default)
            .unwrap();
        let mut txn = db.write_tx().unwrap();
        for (key, value) in entries {
            txn.insert(keyspace.clone(), key, value);
        }
        txn.commit().unwrap().unwrap();
    }

    pub(super) fn read(path: &Path, keyspace: &str) -> BTreeMap<Vec<u8>, Vec<u8>> {
        let db = OptimisticTxDatabase::builder(path).open().unwrap();
        let keyspace = db
            .keyspace(keyspace, KeyspaceCreateOptions::default)
            .unwrap();
        db.read_tx()
            .iter(&keyspace)
            .map(|entry| {
                let (key, value) = entry.into_inner().unwrap();
                (key.to_vec(), value.to_vec())
            })
            .collect()
    }

    pub(super) fn node_state(path: &Path) {
        use aruna_core::keyspaces::NODE_STATE_KEYSPACE;
        use aruna_core::structs::identity::node_state::{
            BootOrigin, PersistedNodeIdentity, PersistedNodeState, PersistedNodeStatus,
        };

        let state = PersistedNodeState {
            boot_origin: BootOrigin::Onboarded,
            status: PersistedNodeStatus::PendingOnboarding,
            realm_id: REALM,
            net_secret_key: [11u8; 32],
            onboarding_phase: None,
            onboarding_sync_ticket: None,
            identity: PersistedNodeIdentity::User {
                owner: aruna_core::user::id::UserId::nil(REALM),
            },
        };
        // Only the node_state row holds the identity; another row that decodes must not win.
        let other = PersistedNodeState {
            net_secret_key: [99u8; 32],
            ..state.clone()
        };
        write(
            path,
            NODE_STATE_KEYSPACE,
            vec![
                (b"another", postcard::to_allocvec(&other).unwrap()),
                (b"node_state", postcard::to_allocvec(&state).unwrap()),
            ],
        );
    }
}
