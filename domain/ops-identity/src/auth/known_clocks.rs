//! Reads what the author of a change of rights, of a group or of a user knows of the realm.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use aruna_core::admin_documents::{AdminDocumentTarget, KnownClocks};
use aruna_core::calls::IoError;
use aruna_core::keyspaces::DOCUMENT_STATE_KEYSPACE;
use aruna_core::reducer::{AdminDocumentState, decode_reducer_state};
use aruna_core::storage_entries::reducer_state_key;
use aruna_core::structs::identity::realm::RealmId;
use aruna_core::types::{GroupId, Key, KeySpace, Value};

/// The states of the realm config and of the realm roles, for [`known_clocks`]. The transaction
/// that writes the change reads them, so its events name nothing newer than what allowed it.
pub(crate) fn clock_reads(realm_id: RealmId) -> [(KeySpace, Key); 2] {
    let config = AdminDocumentTarget::RealmConfig { realm_id };
    let rights = AdminDocumentTarget::Realm { realm_id };
    [config, rights].map(|target| (DOCUMENT_STATE_KEYSPACE, reducer_state_key(&target)))
}

/// The state of the group that owns a service account, for [`with_group`].
pub(crate) fn group_read(group_id: GroupId) -> (KeySpace, Key) {
    let target = AdminDocumentTarget::Group { group_id };
    (DOCUMENT_STATE_KEYSPACE, reducer_state_key(&target))
}

/// The clocks of the rows [`clock_reads`] names; a state this node lacks was never heard of. A
/// change of the realm roles leaves out its own document, which its own clock covers.
pub(crate) fn known_clocks(
    config: Option<Value>,
    rights: Option<Value>,
) -> Result<KnownClocks, IoError> {
    let nodes = known_state(config)?.map(|config| config.node_clock());
    let rights = known_state(rights)?.map(|rights| rights.clock);
    Ok(KnownClocks {
        nodes: nodes.unwrap_or_default(),
        rights: rights.unwrap_or_default(),
        group: None,
    })
}

/// Adds the clock of the owning group to a change of its service account.
pub(crate) fn with_group(
    known: KnownClocks,
    group_id: GroupId,
    group: Option<Value>,
) -> Result<KnownClocks, IoError> {
    let clock = known_state(group)?.map(|group| group.clock);
    Ok(KnownClocks {
        group: Some((group_id, clock.unwrap_or_default())),
        ..known
    })
}

fn known_state(row: Option<Value>) -> Result<Option<AdminDocumentState>, IoError> {
    let state = row.map(|row| decode_reducer_state(&row)).transpose();
    state.map_err(|error| IoError::Codec(error.to_string()))
}
