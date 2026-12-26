//! Tests that a deleted secret and a setting that is off stay so: on a server that joins later, with
//! a restored author, and with servers that hold different writes.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::super::announce::tests::nodes::check_folder;
use super::super::compare::Comparison;
use super::super::decide::tests::decided_by;
use super::super::decide::{DecideRequest, decide_realm};
use super::super::export::NodeFile;
use super::super::export::tests::states_of;
use super::super::release::Release;
use super::super::release::tests::{mark_later, open_later};
use super::super::rows::{NewRows, OldNode, Run};
use super::super::take::{TakeRequest, take_decision};
use super::super::tests::OldFolder;
use super::*;
use crate::bundle::tests::insert;
use crate::copy::tests::node_rows;
use crate::migrate::announce::{announce_documents, renew_outbox};
use crate::tests::fixtures::{named_kind, open_database};
use aruna_core::admin_documents::{AdminDocumentOperation, AdminDocumentTarget};
use aruna_core::document::{
    DocumentChangeKind, DocumentEvent, DocumentOutboxEvent, DocumentOutboxRecord,
    DocumentSyncRevision,
};
use aruna_core::document_apply::events::{ApplyEventPlan, ApplyOutcome};
use aruna_core::keyspaces::{
    DOCUMENT_STATE_KEYSPACE, REALM_CONFIG_KEYSPACE, SYNC_OUTBOX_KEYSPACE, SYNC_REVISION_KEYSPACE,
};
use aruna_core::row_plan::PlanOperation;
use aruna_core::secret_registers::{SecretInfo, SecretLifecycle, SecretValue};
use aruna_core::secrets::{SecretKind, SecretName, SecretSettings};
use aruna_core::storage_entries::reducer_state_key;
use aruna_core::structs::execution::email::{EMAIL_CATEGORIES, EmailPreference};
use aruna_core::structs::identity::auth::Actor;
use aruna_core::structs::identity::features::Feature;
use aruna_core::structs::identity::realm::RealmConfigDocument;
use aruna_core::structs::placement::record::PlacementRef;
use aruna_core::structs::sync_quarantine::SyncQuarantineIdentity;
use aruna_core::types::GroupId;
use aruna_core::user::id::UserId;
use aruna_ops_identity::sync::outbox::record::{new_identified_record, outbox_write_entry};
use aruna_runner::driver::{DriverContext, drive};
use aruna_runner::testing::{scan_prefix, test_context};
use aruna_storage::storage::memory::MemoryStorage;
use commonstorage::Database;
use std::path::PathBuf;
use ulid::Ulid;

const GROUP: GroupId = Ulid::from_parts(1, 1);
const FIRST: Ulid = Ulid::from_parts(10, 1);

/// One write with the row that it has on every node.
type Written = (DocumentTarget, Vec<u8>, DocumentChange);

/// Three servers of the later release in one realm.
struct Servers {
    folders: [OldFolder; 3],
    nodes: [NodeId; 3],
    realm: RealmId,
    view: WriterView,
}

impl Servers {
    fn new() -> Self {
        let folders = [1, 2, 3].map(|number| OldFolder::new(named_kind(), number));
        folders.iter().for_each(mark_later);
        let old = folders.each_ref().map(open_later);
        let nodes = old.each_ref().map(|old| old.node);
        let realm = old[0].realm;
        // A write names the settings that its author knew.
        let states = old.each_ref().map(|old| config_state(old, realm));
        let view = writer_view(&states[0]);
        Self {
            folders,
            nodes,
            realm,
            view,
        }
    }

    fn user(&self) -> UserId {
        UserId::local(Ulid::from_parts(2, 2), self.realm)
    }

    /// The write number `counter` of the secret by the server `author`.
    fn secret(&self, author: usize, counter: u64, id: Ulid, of: Ulid, body: SecretBody) -> Written {
        let secret = SecretDocument {
            owner: SecretOwner::Group(GROUP),
            name: SecretName::try_from("catalog-key".to_string()).unwrap(),
            stamp: RegisterStamp {
                counter,
                node_id: self.nodes[author],
                write_id: id,
            },
            incarnation: of,
            config_clock: self.view.clock.clone(),
            author: self.user(),
            written_at_ms: counter,
            body,
        };
        let target = DocumentTarget::OwnerSecret {
            realm_id: self.realm,
            owner: secret.owner,
            name: secret.name.clone(),
            part: secret.part(),
            write_id: id,
        };
        (target, secret.to_bytes().unwrap(), self.change(author, id))
    }

    fn change(&self, author: usize, event_id: Ulid) -> DocumentChange {
        DocumentChange {
            base: None,
            current: DocumentSyncRevision {
                generation: 1,
                event_id,
                actor: self.nodes[author],
                updated_at_ms: event_id.timestamp_ms(),
            },
            kind: DocumentChangeKind::Upsert,
            placement: PlacementRef::NIL,
        }
    }

    /// The create of the secret with its rules and its value, all by the server `author`.
    fn create(&self, author: usize, counter: u64, id: Ulid) -> Vec<Written> {
        let created = SecretLifecycle::Created {
            kind: SecretKind::parse("bearer").unwrap(),
            readable: false,
        };
        let info = SecretInfo {
            description: String::new(),
            settings: SecretSettings::new(),
            uses: Vec::new(),
        };
        let at = |later| Ulid::from_parts(id.timestamp_ms() + later, 1);
        let value = self.value(author, counter, at(2), id);
        vec![
            self.secret(author, counter, id, id, SecretBody::Lifecycle(created)),
            self.secret(author, counter, at(1), id, SecretBody::Info(info)),
            value,
        ]
    }

    fn value(&self, author: usize, counter: u64, id: Ulid, of: Ulid) -> Written {
        let sealed = vec![counter as u8; 48];
        let fields = vec!["token".to_string()];
        let value = SecretValue { fields, sealed };
        self.secret(author, counter, id, of, SecretBody::Value(value))
    }

    fn delete(&self, author: usize, counter: u64, id: Ulid) -> Written {
        let deleted = SecretBody::Lifecycle(SecretLifecycle::Deleted);
        self.secret(author, counter, id, FIRST, deleted)
    }

    /// The e-mail setting of the user, on or off.
    fn mail(&self, author: usize, counter: u64, id: Ulid, on: bool) -> Written {
        let categories = EMAIL_CATEGORIES.iter().filter(|_| on);
        let setting = EmailPreference {
            preference_id: id,
            user_id: self.user(),
            stamp: RegisterStamp {
                counter,
                node_id: self.nodes[author],
                write_id: id,
            },
            categories: categories.map(|name| name.to_string()).collect(),
            sealed: on.then(|| vec![1; 48]),
            created_at_ms: 1,
        };
        let target = SettingChannel::Email.target(self.user(), id);
        let bytes = postcard::to_allocvec(&setting).unwrap();
        (target, bytes, self.change(author, id))
    }

    fn store(&self, server: usize, writes: &[Written]) {
        let main = open_database(&self.folders[server].from);
        for (target, bytes, change) in writes {
            insert(
                &main,
                target.storage_keyspace(),
                &target.storage_key(),
                bytes,
            );
            let change = postcard::to_allocvec(change).unwrap();
            insert(
                &main,
                SYNC_REVISION_KEYSPACE,
                &sync_revision_key(target),
                &change,
            );
        }
    }

    /// What the server `number` announces of secrets and settings, in the order of its outbox.
    fn announced(&self, number: usize) -> Vec<DocumentOutboxRecord> {
        let old = open_later(&self.folders[number]);
        let database = Database::memory();
        let mut run = Run::new(&old, NewRows::stored(database.clone()));
        announce_documents(&mut run).unwrap();
        run.new.finish().unwrap();
        assert_eq!(run.problems, Vec::<String>::new());
        let rows = crate::copy::tests::database_rows(&database).into_iter();
        let rows = rows.filter(|((space, _), _)| space == SYNC_OUTBOX_KEYSPACE);
        let records = rows.map(|(_, value)| decode::<DocumentOutboxRecord>(&value).unwrap());
        let is_register = |record: &DocumentOutboxRecord| {
            REGISTER_SPACES.contains(&record.target.storage_keyspace())
        };
        records.filter(is_register).collect()
    }

    /// The migrated servers with the files of their export.
    fn exported(self) -> [(OldFolder, PathBuf); 3] {
        self.folders.map(|folder| {
            let output = folder.run(false).unwrap();
            assert_eq!(output.problems, Vec::<String>::new());
            states_of(folder)
        })
    }
}

fn config_key(realm_id: RealmId) -> Vec<u8> {
    reducer_state_key(&AdminDocumentTarget::RealmConfig { realm_id }).to_vec()
}

fn config_state(old: &OldNode, realm_id: RealmId) -> AdminDocumentState {
    let state = old.get(DOCUMENT_STATE_KEYSPACE, &config_key(realm_id));
    decode(&state.unwrap().unwrap()).unwrap()
}

/// Hides the compute page of the portal, as an administrator of the realm does.
fn hide_compute(folder: &OldFolder) {
    let old = folder.open();
    let (realm_id, node_id) = (old.realm, old.node);
    let (mut state, mut config) = (config_state(&old, realm_id), old.config().unwrap().clone());
    drop(old);
    let features = BTreeMap::from([("compute".to_string(), false)]);
    let actor = Actor {
        node_id,
        user_id: UserId::nil(realm_id),
        realm_id,
    };
    let op = AdminDocumentOperation::ConfigPortalSet {
        features: features.clone(),
    };
    let event = Ulid::generate();
    state.apply_operation(&actor, op, event).unwrap();
    config.portal_features = features;
    let main = open_database(&folder.from);
    let state = postcard::to_allocvec(&state).unwrap();
    insert(
        &main,
        DOCUMENT_STATE_KEYSPACE,
        &config_key(realm_id),
        &state,
    );
    let config = postcard::to_allocvec(&config).unwrap();
    insert(&main, REALM_CONFIG_KEYSPACE, realm_id.as_bytes(), &config);
}

/// Tells a server that has nothing yet what the `records` say, one after the other. Answers what it
/// holds after each of them.
async fn learn(
    context: &DriverContext,
    realm_id: RealmId,
    records: &[DocumentOutboxRecord],
) -> Vec<Vec<RegisterWrite>> {
    let mut held = Vec::new();
    for (position, record) in (0..).zip(records) {
        let DocumentOutboxEvent::Upsert { bytes, change } = record.event.clone() else {
            panic!("a register is never deleted");
        };
        let topic = record.target.sync_topic_id(realm_id, &PlacementRef::NIL);
        let publisher = irokle::PeerId::from_bytes(*record.node_id.as_bytes());
        let actor = irokle::actor_id_for(topic, publisher);
        let plan = ApplyEventPlan {
            topic_id: topic,
            actor_id: actor,
            realm_id,
            identity: SyncQuarantineIdentity {
                topic,
                actor,
                actor_seq: 1,
                position,
            },
            event: DocumentEvent::Upsert {
                event_id: record.outbox_id,
                target: record.target.clone(),
                bytes,
                change,
            },
        };
        let applied = drive(PlanOperation::new(plan), context).await.unwrap();
        assert!(
            matches!(applied, ApplyOutcome::Applied { .. }),
            "{applied:?}"
        );
        let mut writes = Vec::new();
        for space in REGISTER_SPACES {
            for (_, value) in scan_prefix(&context.storage_handle, space, b"").await {
                let write = RegisterWrite::read(realm_id, (space, &value), |_| Ok(None));
                writes.push(write.unwrap());
            }
        }
        held.push(writes);
    }
    held
}

/// The ids of the writes that count, in the order of their stamps.
fn counted(writes: &[RegisterWrite], view: &WriterView) -> Vec<Ulid> {
    let writes = counting_writes(writes, view).into_values().flatten();
    writes.map(|write| write.stamp.write_id).collect()
}

fn read_all(servers: &Servers, writes: &[Written]) -> Vec<RegisterWrite> {
    let read = |(target, bytes, change): &Written| {
        let space = target.storage_keyspace();
        let change = postcard::to_allocvec(change).unwrap();
        RegisterWrite::read(servers.realm, (space, bytes), |_| Ok(Some(change))).unwrap()
    };
    writes.iter().map(read).collect()
}

#[test]
fn last_writes_count() {
    let servers = Servers::new();
    let ids = |writes: &[Written]| counted(&read_all(&servers, writes), &servers.view);
    let at = |ms| Ulid::from_parts(ms, 1);
    let mut writes = servers.create(0, 1, FIRST);
    assert_eq!(ids(&writes), [FIRST, at(11), at(12)]);
    // A new value replaces only the value.
    writes.push(servers.value(1, 2, at(20), FIRST));
    assert_eq!(ids(&writes), [FIRST, at(11), at(20)]);
    // Of a deleted secret nothing but the delete counts, also after a late value for it.
    writes.push(servers.delete(2, 3, at(30)));
    writes.push(servers.value(0, 9, at(31), FIRST));
    assert_eq!(ids(&writes), [at(30)]);
    // A secret made anew has its own rules and value.
    writes.extend(servers.create(1, 4, at(40)));
    assert_eq!(ids(&writes), [at(40), at(41), at(42)]);
    // A write from outside of the realm never counts, however late it is.
    let mut foreign = read_all(&servers, &[servers.delete(0, 99, at(50))]);
    let stranger = iroh::SecretKey::from_bytes(&[77; 32]).public();
    foreign[0].stamp.node_id = stranger;
    foreign[0].secret.as_mut().unwrap().stamp.node_id = stranger;
    foreign.extend(read_all(&servers, &writes));
    assert_eq!(counted(&foreign, &servers.view), [at(40), at(41), at(42)]);

    let mut mails = vec![servers.mail(0, 1, at(1), true)];
    assert_eq!(ids(&mails), [at(1)]);
    mails.push(servers.mail(1, 2, at(2), false));
    mails.push(servers.mail(0, 1, at(3), true));
    assert_eq!(
        ids(&mails),
        [at(2)],
        "a setting that is off counts like any other"
    );
}

/// The server that joins later gets the announcements in any order, and never sees an older value.
#[tokio::test]
async fn joined_server_learns() {
    let servers = Servers::new();
    let at = |ms| Ulid::from_parts(ms, 1);
    let mut writes = servers.create(0, 1, FIRST);
    writes.push(servers.delete(1, 2, at(30)));
    writes.push(servers.mail(0, 1, at(1), true));
    writes.push(servers.mail(2, 2, at(2), false));
    (0..3).for_each(|number| servers.store(number, &writes));
    let told = [0, 1, 2].map(|number| servers.announced(number));
    let ids = told.each_ref().map(|records| {
        let ids = records.iter().map(|record| record.outbox_id);
        ids.collect::<Vec<_>>()
    });
    assert_eq!(ids, [vec![], vec![at(30)], vec![at(2)]]);
    for order in [[0, 1, 2], [2, 1, 0]] {
        let context = test_context(MemoryStorage::open());
        let records: Vec<_> = order
            .iter()
            .flat_map(|number| told[*number].clone())
            .collect();
        for held in learn(&context, servers.realm, &records).await {
            for write in &held {
                let is_off = [at(30), at(2)].contains(&write.stamp.write_id);
                assert!(is_off, "the server saw {write:?}");
            }
        }
    }

    // The same with a secret and a setting that live: only the newest values travel.
    let servers = Servers::new();
    let mut writes = servers.create(0, 1, FIRST);
    writes.push(servers.value(2, 2, at(20), FIRST));
    writes.push(servers.mail(0, 1, at(1), false));
    writes.push(servers.mail(1, 2, at(2), true));
    (0..3).for_each(|number| servers.store(number, &writes));
    let records: Vec<_> = (0..3)
        .flat_map(|number| servers.announced(number))
        .collect();
    let context = test_context(MemoryStorage::open());
    let held = learn(&context, servers.realm, &records).await;
    let last = held.last().unwrap();
    assert_eq!(last.len(), 4);
    assert_eq!(
        counted(last, &servers.view),
        counted(&read_all(&servers, &writes), &servers.view)
    );
    let old_value = |write: &RegisterWrite| write.stamp.write_id == at(12);
    assert!(!held.iter().flatten().any(old_value));
}

