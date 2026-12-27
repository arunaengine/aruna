//! Finds the writes of secrets and notification settings that count. Servers share each write once
//! and keep all of them, so an older one must never reach a node that lacks the newer one.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::rows::{RowError, decode};
use crate::migrate::refused;
use aruna_core::document::{DocumentChange, DocumentTarget};
use aruna_core::id::NodeId;
use aruna_core::keyspaces::{
    EMAIL_SETTINGS_KEYSPACE, OWNER_SECRETS_KEYSPACE, WEBHOOK_SETTINGS_KEYSPACE,
};
use aruna_core::reducer::AdminDocumentState;
use aruna_core::register::{RegisterStamp, current_write};
use aruna_core::secret_registers::{
    SecretBody, SecretDocument, SecretOwner, SecretPart, current_entry,
};
use aruna_core::storage_entries::sync_revision_key;
use aruna_core::structs::execution::setting::SettingChannel;
use aruna_core::structs::identity::realm::RealmId;
use aruna_core::sync_checks::validate_register_upsert;
use aruna_ops_identity::secrets::owner::WriterView;
use commonstorage::backup::BackupError;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};

/// The keyspaces of the writes.
pub(super) const REGISTER_SPACES: [&str; 3] = [
    OWNER_SECRETS_KEYSPACE,
    EMAIL_SETTINGS_KEYSPACE,
    WEBHOOK_SETTINGS_KEYSPACE,
];

/// One stored write, without what it seals.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub(super) struct RegisterWrite {
    pub(super) target: DocumentTarget,
    /// The secret or setting it belongs to, as an operator knows it.
    pub(super) name: String,
    /// Only a secret has more than one register.
    secret: Option<SecretDocument>,
    stamp: RegisterStamp,
    /// The hash of the stored bytes.
    pub(super) hash: [u8; 32],
    /// Its revision, without which its author cannot announce it.
    pub(super) change: Option<DocumentChange>,
}

impl RegisterWrite {
    /// Reads the row `value` of the keyspace `space`. `revision` looks up a row of the revisions.
    pub(super) fn read(
        realm_id: RealmId,
        (space, value): (&str, &[u8]),
        revision: impl FnOnce(&[u8]) -> Result<Option<Vec<u8>>, BackupError>,
    ) -> Result<Self, RowError> {
        let (target, name, secret, stamp) = if space == OWNER_SECRETS_KEYSPACE {
            let mut secret: SecretDocument = decode(value)?;
            let target = DocumentTarget::OwnerSecret {
                realm_id,
                owner: secret.owner,
                name: secret.name.clone(),
                part: secret.part(),
                write_id: secret.stamp.write_id,
            };
            if let SecretBody::Value(sealed) = &mut secret.body {
                sealed.sealed.clear();
            }
            let owner = match secret.owner {
                SecretOwner::User(user_id) => format!("user {user_id}"),
                SecretOwner::Group(group_id) => format!("group {group_id}"),
            };
            let name = format!("the secret {:?} of {owner}", secret.name.as_str());
            let stamp = secret.stamp;
            (target, name, Some(secret), stamp)
        } else {
            let (channel, what) = match space == EMAIL_SETTINGS_KEYSPACE {
                true => (SettingChannel::Email, "e-mail"),
                false => (SettingChannel::Webhook, "webhook"),
            };
            let head = channel.head(value)?;
            let name = format!("the {what} setting of user {}", head.owner);
            (channel.target(head.owner, head.id), name, None, head.stamp)
        };
        let change = revision(&sync_revision_key(&target))?;
        let change: Option<DocumentChange> = change.map(|row| decode(&row)).transpose()?;
        if let Some(change) = &change {
            validate_register_upsert(&target, value, change).map_err(RowError::unreadable)?;
        }
        Ok(Self {
            target,
            name,
            secret,
            stamp,
            hash: *blake3::hash(value).as_bytes(),
            change,
        })
    }

    pub(super) fn author(&self) -> NodeId {
        self.stamp.node_id
    }
}

/// The writes that count by the settings in `view`, by the name of their secret or setting: the last
/// create or delete of a secret with the rules and the value of that create, and the last write of a
/// setting. A delete and a setting that is off count like any other write.
pub(super) fn counting_writes<'a>(
    writes: &'a [RegisterWrite],
    view: &WriterView,
) -> BTreeMap<&'a str, Vec<&'a RegisterWrite>> {
    let mut names: BTreeMap<&str, Vec<&RegisterWrite>> = BTreeMap::new();
    for write in writes {
        names.entry(&write.name).or_default().push(write);
    }
    for writes in names.values_mut() {
        let secrets = || writes.iter().filter_map(|write| write.secret.as_ref());
        let counted: BTreeSet<_> = match current_entry(secrets(), |secret| view.counts(secret)) {
            Some(entry) => {
                let parts = [Some(entry.lifecycle), entry.info, entry.value];
                let parts = parts.into_iter().flatten();
                parts.map(|secret| secret.stamp).collect()
            }
            // Without an entry the last write that made or deleted the secret is a delete.
            None => {
                let lives = secrets().filter(|secret| {
                    secret.part() == SecretPart::Lifecycle
                        && secret.check().is_ok()
                        && view.counts(secret)
                });
                let deleted = current_write(lives.map(|secret| secret.stamp), |stamp| *stamp);
                let settings = writes.iter().filter(|write| write.secret.is_none());
                let setting = current_write(settings.map(|write| write.stamp), |stamp| *stamp);
                deleted.into_iter().chain(setting).collect()
            }
        };
        writes.retain(|write| counted.contains(&write.stamp));
        writes.sort_by_key(|write| write.stamp);
    }
    names.retain(|_, writes| !writes.is_empty());
    names
}

/// What a state of the realm settings says about the servers that may write.
pub(super) fn writer_view(state: &AdminDocumentState) -> WriterView {
    WriterView {
        clock: state.clock.clone(),
        intervals: state.node_intervals(),
    }
}

/// Refuses servers that do not agree about the writes that count, by their own settings and by the
/// `joined` ones. A node that joins later gets each write from its author alone, so it could never
/// learn of a delete that the author lacks, and would show what was deleted.
pub(super) fn check_agreed(
    servers: &[(NodeId, WriterView, &[RegisterWrite])],
    joined: &WriterView,
) -> Result<(), BackupError> {
    let known: Vec<_> = servers
        .iter()
        .map(|(_, view, writes)| {
            (
                counting_writes(writes, view),
                counting_writes(writes, joined),
            )
        })
        .collect();
    let names: BTreeSet<&str> = known
        .iter()
        // One that waits for a part of the settings counts nowhere yet, only once they are joined.
        .flat_map(|(own, joined)| own.keys().chain(joined.keys()).copied())
        .collect();
    let mut open = Vec::new();
    for name in names {
        let first = known.first().and_then(|(own, _)| own.get(name));
        let is_same = |(own, joined): &(BTreeMap<_, _>, BTreeMap<_, _>)| {
            own.get(name) == first && joined.get(name) == first
        };
        let writes = first.into_iter().flatten();
        let mut lost = writes.filter(|write| {
            let is_known = servers.iter().any(|(node, ..)| *node == write.author());
            !is_known || write.change.is_none()
        });
        if !known.iter().all(is_same) {
            open.push(format!(
                "{name}: the servers do not hold the same last writes"
            ));
        } else if let Some(write) = lost.next() {
            let author = write.author();
            open.push(format!(
                "{name}: only node {author} may announce it, which is not in the realm or lacks its \
                 revision"
            ));
        }
    }
    match open.is_empty() {
        true => Ok(()),
        false => Err(refused(format!(
            "a server that joins later could show an older or deleted value of these secrets and \
             settings:\n- {}\nStart all nodes of the old release again until they agree. If that does \
             not help, write each of them there once more, and create a deleted secret again before \
             you delete it",
            open.join("\n- ")
        ))),
    }
}

#[cfg(test)]
#[path = "registers_tests.rs"]
mod tests;
