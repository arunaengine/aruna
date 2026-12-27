//! Finds the writes of secrets and notification settings that count. Servers share each write once
//! and keep all of them, so an older one must never reach a node that lacks the newer one.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::{DecisionError, refused};
use crate::secrets::owner::WriterView;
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
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
use ulid::Ulid;

/// The keyspaces of the writes.
pub const REGISTER_SPACES: [&str; 3] = [
    OWNER_SECRETS_KEYSPACE,
    EMAIL_SETTINGS_KEYSPACE,
    WEBHOOK_SETTINGS_KEYSPACE,
];

/// One stored write.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct RegisterWrite {
    pub target: DocumentTarget,
    /// The secret or setting it belongs to, as an operator knows it.
    pub name: String,
    /// Only a secret has more than one register.
    secret: Option<SecretDocument>,
    stamp: RegisterStamp,
    /// The stored bytes, with what they seal.
    pub value: Vec<u8>,
    /// Its revision, without which its author cannot announce it.
    pub change: Option<DocumentChange>,
}

impl RegisterWrite {
    /// Reads the row `value` of the keyspace `space`. `revision` looks up a row of the revisions.
    pub fn read<E: From<DecisionError>>(
        realm_id: RealmId,
        (space, value): (&str, &[u8]),
        revision: impl FnOnce(&[u8]) -> Result<Option<Vec<u8>>, E>,
    ) -> Result<Self, E> {
        let mut write = Self::of_row(realm_id, (space, value))?;
        if let Some(row) = revision(&sync_revision_key(&write.target))? {
            let change: DocumentChange = decode(&row)?;
            validate_register_upsert(&write.target, value, &change).map_err(refused)?;
            write.change = Some(change);
        }
        Ok(write)
    }

    fn of_row(realm_id: RealmId, (space, value): (&str, &[u8])) -> Result<Self, DecisionError> {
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
            let head = (channel.head(value)).map_err(|error| refused(error.to_string()))?;
            let name = format!("the {what} setting of user {}", head.owner);
            (channel.target(head.owner, head.id), name, None, head.stamp)
        };
        Ok(Self {
            target,
            name,
            secret,
            stamp,
            value: value.to_vec(),
            change: None,
        })
    }

    pub fn author(&self) -> NodeId {
        self.stamp.node_id
    }

    pub fn write_id(&self) -> Ulid {
        self.stamp.write_id
    }
}

/// The writes that count by the settings in `view`, by the name of their secret or setting: the last
/// create or delete of a secret with the rules and the value of that create, and the last write of a
/// setting. A delete and a setting that is off count like any other write.
pub fn counting_writes<'a>(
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
pub fn writer_view(state: &AdminDocumentState) -> WriterView {
    WriterView {
        clock: state.clock.clone(),
        intervals: state.node_intervals(),
    }
}

/// What a decision does with the writes of all servers.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct SettledWrites {
    /// The writes that count and that some server lacks.
    pub stored: Vec<RegisterWrite>,
    /// Older writes that every server deletes, since a server that joins later could take one of
    /// them for the last.
    pub dropped: Vec<DocumentTarget>,
    /// What an operator has to know, one line for each secret or setting.
    pub told: Vec<String>,
}

/// Finds the last writes of all `servers` by the `joined` settings, so that each server gets them.
/// A server that joins later gets each write from its author alone. Where the author cannot announce
/// the last one any more, the older ones go, so that nobody ever shows them again.
pub fn settle_writes(servers: &[(NodeId, &[RegisterWrite])], joined: &WriterView) -> SettledWrites {
    let mut writes: BTreeMap<Vec<u8>, RegisterWrite> = BTreeMap::new();
    for write in servers.iter().flat_map(|(_, writes)| *writes) {
        let known = writes.entry(sync_revision_key(&write.target).to_vec());
        let known = known.or_insert_with(|| write.clone());
        if known.change.is_none() {
            known.change.clone_from(&write.change);
        }
    }
    let writes: Vec<_> = writes.into_values().collect();
    let holds = |server: &[RegisterWrite], write: &RegisterWrite| {
        let mut held = server.iter().filter(|held| held.target == write.target);
        held.next().is_some_and(|held| held.change.is_some())
    };
    let mut settled = SettledWrites::default();
    for (name, last) in counting_writes(&writes, joined) {
        let is_announced = |write: &&RegisterWrite| {
            let mut author = servers.iter().filter(|(node, _)| *node == write.author());
            author.any(|(_, server)| holds(server, write))
        };
        if !last.iter().all(|write| is_announced(write)) {
            let older = writes.iter().filter(|write| write.name == name);
            let older = older.filter(|write| !last.contains(write));
            settled
                .dropped
                .extend(older.map(|write| write.target.clone()));
            settled.told.push(format!(
                "{name}: the server that wrote it last is gone or lost its note about it, so a \
                 server that joins later does not get it. Save it once more"
            ));
        }
        for write in last {
            if !servers.iter().all(|(_, server)| holds(server, write)) {
                settled.stored.push(write.clone());
            }
        }
    }
    settled
}

fn decode<T: DeserializeOwned>(row: &[u8]) -> Result<T, DecisionError> {
    match postcard::take_from_bytes(row) {
        Ok((value, [])) => Ok(value),
        Ok(_) => Err(refused("a row is too long".to_string())),
        Err(error) => Err(refused(error.to_string())),
    }
}
