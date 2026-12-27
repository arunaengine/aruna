//! Tests that every node of a packed realm holds the same documents after it took the decision.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::super::announce::tests::nodes::{
    admit, check_folder, hand_over, meet, stored_config, wait_until, write_rows,
};
use super::super::compare::Comparison;
use super::super::decide::realm_key;
use super::super::decide::tests::{decided, decided_by};
use super::super::export::tests::states_of;
use super::super::rows::decode;
use super::super::tests::OldFolder;
use super::*;
use crate::bundle::tests::insert;
use crate::copy::tests::{NodeRows, node_rows};
use crate::migrate::peer_tests::Peer;
use crate::tests::fixtures::{named_kind, open_database};
use aruna_core::admin_documents::AdminDocumentTarget;
use aruna_core::document::DocumentTarget;
use aruna_core::keyspaces::{
    AUTH_KEYSPACE, DISTRIBUTION_KEYSPACE, DOCUMENT_CONFLICT_KEYSPACE, DOCUMENT_STATE_KEYSPACE,
    FEDERATION_KEYSPACE, GROUP_DELETE_KEYSPACE, GROUP_KEYSPACE, NODE_STATE_KEY,
    NODE_STATS_KEYSPACE, OWNER_INDEX_KEYSPACE, REALM_CONFIG_KEYSPACE, SUBJECT_CLAIMS_KEYSPACE,
    SUBJECT_INDEX_KEYSPACE, SYNC_OUTBOX_KEYSPACE, USER_KEYSPACE,
};
use aruna_core::placement::target_placement_ref;
use aruna_core::storage_entries::reducer_state_key;
use aruna_core::structs::identity::auth::NodeCapabilities;
use aruna_core::structs::identity::group::{Group, GroupAuthorizationDocument};
use aruna_core::structs::identity::group_delete::{GroupDeletePhase, GroupDeleteRecord};
use aruna_core::structs::identity::node_state::PersistedNodeState;
use aruna_core::structs::identity::realm::{
    RealmAuthorizationDocument, RealmConfigDocument, RealmId, RealmNodeKind,
};
use aruna_core::structs::identity::user::User;
use aruna_core::structs::identity::user::vault::{VaultRevision, head_rows};
use aruna_ops_identity::groups::deletion::coordinator::InstallOnboardingOperation;
use aruna_ops_identity::onboarding::issue_ticket::{IssueSyncInput, IssueSyncOperation};
use commonstorage::KeyspaceOptions;
use serde::de::DeserializeOwned;
use std::collections::BTreeSet;
use tokio::runtime::Runtime;

/// The rows in which all nodes of a realm have to agree.
const SHARED: [&str; 11] = [
    DOCUMENT_STATE_KEYSPACE,
    DOCUMENT_CONFLICT_KEYSPACE,
    AUTH_KEYSPACE,
    GROUP_KEYSPACE,
    REALM_CONFIG_KEYSPACE,
    SUBJECT_CLAIMS_KEYSPACE,
    SUBJECT_INDEX_KEYSPACE,
    OWNER_INDEX_KEYSPACE,
    USER_KEYSPACE,
    DISTRIBUTION_KEYSPACE,
    FEDERATION_KEYSPACE,
];

#[tokio::test]
async fn nodes_agree_afterwards() {
    let (nodes, cut) = decided([1, 2, 3]);
    let mut taken = Vec::new();
    for (folder, _) in &nodes {
        let request = TakeRequest {
            database_path: folder.to.clone(),
            cut: cut.clone(),
        };
        let before = node_rows(&folder.to);
        let documents = take(&request).await.unwrap();
        let rows = node_rows(&folder.to);
        only_adds(&before, &rows, RealmCut::open(&cut).unwrap().realm_id);
        let open = (NODE_STATE_KEYSPACE.to_string(), MIGRATION_ROW.to_vec());
        assert!(!rows.contains_key(&open), "the node may start");
        let again = take(&request).await.unwrap_err().to_string();
        assert!(again.contains("does not wait for a decision"), "{again}");
        taken.push((documents, shared(&rows)));
    }
    let (first, others) = taken.split_first().unwrap();
    for (documents, rows) in others {
        assert_eq!(*documents, first.0);
        let keys: BTreeSet<_> = rows.keys().chain(first.1.keys()).collect();
        let differ = keys
            .into_iter()
            .filter(|key| rows.get(*key) != first.1.get(*key));
        let differ = differ.map(|(space, key)| {
            let held = [&first.1, rows].map(|rows| {
                let row = rows.get(&(space.clone(), key.clone()));
                row.map(|value| (value.len(), blake3::hash(value).to_hex()[..8].to_string()))
            });
            format!("{space} {}: {held:?}", hex::encode(key))
        });
        assert_eq!(differ.collect::<Vec<_>>(), Vec::<String>::new());
    }
}

/// The first save of a vault on the first node, with the key of the node that signed it.
fn first_save(folders: &[OldFolder; 3]) -> (iroh::SecretKey, VaultRevision) {
    let rows = node_rows(&folders[0].from);
    let first = rows
        .iter()
        .find(|((space, _), _)| space == VAULT_REVISION_KEYSPACE);
    let first: VaultRevision = decode(first.unwrap().1).unwrap();
    let mut keys = folders.iter().map(|folder| {
        let state = (NODE_STATE_KEYSPACE.to_string(), NODE_STATE_KEY.to_vec());
        let state: PersistedNodeState = decode(&node_rows(&folder.from)[&state]).unwrap();
        iroh::SecretKey::from_bytes(&state.net_secret_key)
    });
    let author = keys.find(|key| key.public() == first.node_id);
    (author.unwrap(), first)
}

/// The save with `payload` that replaces `save`, or without one the deletion by its user.
fn next_save(key: &iroh::SecretKey, save: &VaultRevision, payload: Option<&str>) -> VaultRevision {
    let mut next = VaultRevision {
        revision_id: save.revision_id.increment().unwrap(),
        predecessors: vec![save.revision_id],
        payload: payload.map(String::from),
        signature: None,
        ..save.clone()
    };
    next.signature = Some(key.sign(&next.signing_bytes().unwrap()));
    next
}

/// Gives an old node these saves one after the other, or only the marks of what they replace.
fn store_saves(folder: &OldFolder, saves: [&VaultRevision; 2], stores: bool) {
    let database = open_database(&folder.from);
    for save in saves {
        let (writes, deletes) = head_rows(save, &save.to_bytes().unwrap()).unwrap();
        for (space, key, value) in &writes {
            if stores || *space == VAULT_RETIRED_KEYSPACE {
                insert(&database, space, key, value);
            }
        }
        for (space, key) in deletes {
            let rows = database.keyspace(space, KeyspaceOptions::default());
            rows.unwrap().remove(key).unwrap();
        }
    }
}

/// Lets the second and the third node replace the first save of a vault with another one, and that
/// with the deletion by its user. Without `stores` they keep only the marks of both.
pub(in crate::migrate) fn replace_saves(
    folders: &[OldFolder; 3],
    stores: bool,
) -> [VaultRevision; 3] {
    let (key, first) = first_save(folders);
    let second = next_save(&key, &first, first.payload.as_deref());
    let deletion = next_save(&key, &second, None);
    for folder in &folders[1..] {
        store_saves(folder, [&second, &deletion], stores);
    }
    [first, second, deletion]
}

/// The saves of the vault of `save` that a node still has.
fn heads(rows: &NodeRows, save: &VaultRevision) -> Vec<Ulid> {
    let saves = rows
        .iter()
        .filter(|((space, _), _)| space == VAULT_REVISION_KEYSPACE);
    let saves = saves.map(|(_, value)| decode::<VaultRevision>(value).unwrap());
    let of_user = saves.filter(|other| other.user_id == save.user_id);
    of_user.map(|save| save.revision_id).collect()
}

/// The saves of vaults that a node lists or announces, by their keys.
fn told_saves(rows: &NodeRows) -> Vec<Vec<u8>> {
    let told = rows
        .iter()
        .filter_map(|((space, _), value)| match &space[..] {
            SHARD_MANIFEST_KEYSPACE => Some(decode::<ShardManifestEntry>(value).unwrap().target),
            SYNC_OUTBOX_KEYSPACE => Some(decode::<DocumentOutboxRecord>(value).unwrap().target),
            _ => None,
        });
    let told = told.filter(|target| matches!(target, DocumentTarget::VaultRevision { .. }));
    told.map(|target| target.storage_key().to_vec()).collect()
}

// The other nodes lost the later save and only remember that it replaced the first one. So the first
// one may be the last that anybody has, and it stays.
#[tokio::test]
async fn last_save_stays() {
    let folders = [1, 2, 3].map(|number| OldFolder::new(named_kind(), number));
    let [first, ..] = replace_saves(&folders, false);
    let (nodes, cut) = decided_by(folders.map(|folder| {
        assert_eq!(folder.run(false).unwrap().problems, Vec::<String>::new());
        states_of(folder)
    }));
    let database_path = nodes[0].0.to.clone();
    take(&TakeRequest { database_path, cut }).await.unwrap();
    let rows = node_rows(&nodes[0].0.to);
    assert_eq!(heads(&rows, &first), [first.revision_id]);
    let key = first.target().storage_key().to_vec();
    let told = told_saves(&rows).into_iter().filter(|told| *told == key);
    assert_eq!(told.count(), 2, "it is listed and announced");
}

// A mark needs a valid later save that its own node announces. The first save proves nothing.
#[test]
fn marks_need_proof() {
    let folders = [1, 2, 3].map(|number| OldFolder::new(named_kind(), number));
    let [first, _, deletion] = replace_saves(&folders, true);
    let folder = &folders[1];
    folder.run(false).unwrap();
    let marks = || {
        let node = NodeStates::read(&open_database(&folder.to)).unwrap();
        node.replaced_saves.len()
    };
    let before = marks();
    let rows = node_rows(&folder.to);
    let mut announced = rows
        .iter()
        .filter(|((space, _), _)| space == SYNC_OUTBOX_KEYSPACE);
    let found = announced.find_map(|((_, key), value)| {
        let record: DocumentOutboxRecord = decode(value).unwrap();
        (record.target == deletion.target()).then_some((key, record))
    });
    let (key, mut record) = found.unwrap();
    let unsigned = VaultRevision {
        signature: None,
        ..deletion
    };
    for save in [unsigned, first] {
        let bytes = save.to_bytes().unwrap();
        record.target = save.target();
        record.event = DocumentOutboxEvent::Upsert {
            bytes: bytes.clone(),
            change: save.sync_change(),
        };
        let value = postcard::to_allocvec(&record).unwrap();
        // The store agrees with the announcement, so only the save itself can be at fault.
        let stored = save.target().storage_key();
        for (space, key, value) in [
            (SYNC_OUTBOX_KEYSPACE, &key[..], &value),
            (VAULT_REVISION_KEYSPACE, &stored[..], &bytes),
        ] {
            insert(&open_database(&folder.to), space, key, value);
        }
        assert_eq!(before - marks(), 2);
    }
}

// The user deleted another save on another device, which proves nothing about the first one. If the
// save after the first one is lost, the node is damaged, and nobody can decide with it.
#[test]
fn proof_needs_head() {
    let folders = [1, 2, 3].map(|number| OldFolder::new(named_kind(), number));
    let (key, first) = first_save(&folders);
    let second = next_save(&key, &first, Some("live"));
    let separate = VaultRevision {
        revision_id: second.revision_id.increment().unwrap(),
        predecessors: Vec::new(),
        ..first.clone()
    };
    let folder = &folders[1];
    let deletion = next_save(&key, &separate, None);
    store_saves(folder, [&second, &deletion], true);
    folder.run(false).unwrap();
    let database = open_database(&folder.to);
    let proven = NodeStates::read(&database).unwrap().replaced_saves;
    assert!(proven.contains(&first.target()) && !proven.contains(&second.target()));

    let saves = database.keyspace(VAULT_REVISION_KEYSPACE, KeyspaceOptions::default());
    let (saves, key) = (saves.unwrap(), second.target().storage_key());
    let other = first.to_bytes().unwrap();
    for damage in [None, Some(other)] {
        match damage {
            None => saves.remove(key.clone()).unwrap(),
            Some(other) => saves.insert(key.clone(), other).unwrap(),
        }
        let error = NodeStates::read(&database).unwrap_err().to_string();
        assert!(error.contains(&second.revision_id.to_string()), "{error}");
        assert!(error.contains(&second.user_id.to_string()), "{error}");
    }
}

// A healthy node may still have wanted to tell of saves that were replaced since. The migration
// tells only of what the node has.
#[test]
fn stale_announcements_go() {
    let folders = [1, 2, 3].map(|number| OldFolder::new(named_kind(), number));
    let [first, second, _] = replace_saves(&folders, true);
    let rows = node_rows(&folders[0].from);
    let mut waiting = rows.iter().filter_map(|((space, _), value)| {
        let is_outbox = space == SYNC_OUTBOX_KEYSPACE;
        is_outbox.then(|| decode::<DocumentOutboxRecord>(value).unwrap())
    });
    let mut record = waiting.next().unwrap();
    let folder = &folders[1];
    for save in [&first, &second] {
        record.target = save.target();
        record.event = DocumentOutboxEvent::Upsert {
            bytes: save.to_bytes().unwrap(),
            change: save.sync_change(),
        };
        let value = postcard::to_allocvec(&record).unwrap();
        let (database, key) = (open_database(&folder.from), save.revision_id.to_bytes());
        insert(&database, SYNC_OUTBOX_KEYSPACE, &key, &value);
    }
    assert_eq!(folder.run(false).unwrap().problems, Vec::<String>::new());
    let proven = NodeStates::read(&open_database(&folder.to)).unwrap();
    for save in [first, second] {
        assert!(proven.replaced_saves.contains(&save.target()));
    }
}

// One node missed that a save of a vault was replaced and that its user then deleted the vault. The
// deletion names only the later save, so nothing else would tell the node that its save is gone.
#[tokio::test]
async fn deleted_saves_stay() {
    let folders = [1, 2, 3].map(|number| OldFolder::new(named_kind(), number));
    let [first, second, deletion] = replace_saves(&folders, true);
    let (nodes, cut) = decided_by(folders.map(|folder| {
        assert_eq!(folder.run(false).unwrap().problems, Vec::<String>::new());
        states_of(folder)
    }));
    let held = heads(&node_rows(&nodes[0].0.to), &first);
    assert_eq!(held, [first.revision_id]);
    for (number, (folder, _)) in (1..).zip(&nodes) {
        let request = TakeRequest {
            database_path: folder.to.clone(),
            cut: cut.clone(),
        };
        take(&request).await.unwrap();
        let rows = node_rows(&folder.to);
        // The first node learns of the deletion from the announcements of the others.
        let expected: &[Ulid] = match number {
            1 => &[],
            _ => &[deletion.revision_id],
        };
        assert_eq!(heads(&rows, &first), expected, "node {number}");
        let gone = [&first, &second].map(|save| save.target().storage_key().to_vec());
        // The first node marks only the save that it had, and never knew of the second one.
        for (at, key) in gone.iter().enumerate() {
            let marker = (VAULT_RETIRED_KEYSPACE.to_string(), key.clone());
            let is_marked = number > 1 || at == 0;
            assert_eq!(rows.contains_key(&marker), is_marked, "node {number}");
        }
        let mut told = told_saves(&rows).into_iter();
        assert!(told.all(|key| !gone.contains(&key)), "node {number}");
    }
    let folders = nodes
        .iter()
        .flat_map(|(folder, _)| [&folder.from, &folder.to]);
    let files: Vec<_> = folders.map(|folder| check_folder(folder)).collect();
    let mut found = Comparison::read(&files).unwrap();
    found.expected.retain(|text| text.starts_with("vault "));
    let expected = format!(
        "vault {}: changed on new by the decision of the realm",
        first.user_id
    );
    assert_eq!(found.expected, [expected]);
    found
        .differences
        .retain(|text| text.contains(" on new: ") || text.contains("is new on"));
    assert_eq!(found.differences, Vec::<String>::new());
}

#[tokio::test]
async fn refuses_other_nodes() {
    let (nodes, cut) = decided([1, 2, 3]);
    let refusal = async |database_path: PathBuf, cut: PathBuf| {
        let error = take(&TakeRequest { database_path, cut }).await.unwrap_err();
        error.to_string()
    };
    let foreign = cut.with_file_name("foreign");
    let mut other = RealmCut::open(&cut).unwrap();
    other.realm_id = RealmId([9; 32]);
    other.write(&foreign).unwrap();
    let refused = refusal(nodes[0].0.to.clone(), foreign).await;
    assert!(refused.contains("another realm"), "{refused}");
    let without = cut.with_file_name("without");
    let mut other = RealmCut::open(&cut).unwrap();
    other
        .nodes
        .retain(|(_, sum)| *sum != NodeStates::open(&nodes[0].1).unwrap().sum().unwrap());
    other.write(&without).unwrap();
    let refused = refusal(nodes[0].0.to.clone(), without).await;
    assert!(refused.contains("had no part"), "{refused}");
    // The sum in the decision names what the node held at its export.
    let changed = cut.with_file_name("changed");
    let mut other = RealmCut::open(&cut).unwrap();
    other.nodes.iter_mut().for_each(|(_, sum)| sum[0] ^= 1);
    other.write(&changed).unwrap();
    let refused = refusal(nodes[0].0.to.clone(), changed).await;
    assert!(refused.contains("changed after its export"), "{refused}");
    // A file of states is no decision.
    let refused = refusal(nodes[0].0.to.clone(), nodes[0].1.clone()).await;
    assert!(refused.contains("not the kind of file"), "{refused}");
}

/// Whether two rows hold the same. The old release wrote sets, maps and logins in no order.
fn is_same(space: &str, key: &[u8], one: &[u8], other: &[u8]) -> bool {
    fn same<T: DeserializeOwned + PartialEq>(one: &[u8], other: &[u8]) -> bool {
        decode::<T>(one).unwrap() == decode::<T>(other).unwrap()
    }
    match space {
        AUTH_KEYSPACE if key.len() == 16 => same::<GroupAuthorizationDocument>(one, other),
        AUTH_KEYSPACE => same::<RealmAuthorizationDocument>(one, other),
        GROUP_KEYSPACE => same::<Group>(one, other),
        USER_KEYSPACE => {
            let [one, other] = [one, other].map(|value| {
                let mut user: User = decode(value).unwrap();
                user.subject_ids.sort();
                user
            });
            one == other
        }
        _ => one == other,
    }
}

/// The nodes only lacked groups, so each document that was there before stays as it was. The state
/// of the settings takes in what other nodes know of them.
fn only_adds(before: &NodeRows, after: &NodeRows, realm: RealmId) {
    let settings = reducer_state_key(&AdminDocumentTarget::RealmConfig { realm_id: realm });
    let changing = |(space, key): &(String, Vec<u8>)| {
        [NODE_STATE_KEYSPACE, REALM_CONFIG_KEYSPACE].contains(&&space[..])
            || space == DOCUMENT_STATE_KEYSPACE && *key == settings[..]
    };
    let changed = before.iter().filter(|(row, value)| {
        let after = after.get(*row);
        !changing(row) && !after.is_some_and(|after| is_same(&row.0, &row.1, value, after))
    });
    let changed = changed.map(|((space, key), _)| format!("{space} {}", hex::encode(key)));
    assert_eq!(changed.collect::<Vec<_>>(), Vec::<String>::new());
    let added = after.keys().filter(|row| !before.contains_key(*row));
    let added: BTreeSet<_> = added.map(|(space, _)| &space[..]).collect();
    let of_groups = [
        DOCUMENT_STATE_KEYSPACE,
        AUTH_KEYSPACE,
        GROUP_KEYSPACE,
        OWNER_INDEX_KEYSPACE,
        SYNC_OUTBOX_KEYSPACE,
        // The node counts its share of a distributed bucket anew.
        NODE_STATS_KEYSPACE,
    ];
    assert!(added.is_subset(&of_groups.into()), "{added:?}");
}

/// The rights, groups, users and settings that a node holds, without the time up to which it has
/// looked for ended revocations.
fn shared(rows: &NodeRows) -> NodeRows {
    let shared = rows
        .iter()
        .filter(|((space, _), _)| SHARED.contains(&&space[..]));
    let row = |(row, value): (&(String, Vec<u8>), &Vec<u8>)| {
        let mut value = value.clone();
        if row.0 == REALM_CONFIG_KEYSPACE {
            let mut config: RealmConfigDocument = decode(&value).unwrap();
            config.revocation_floor = 0;
            value = postcard::to_allocvec(&config).unwrap();
        }
        (row.clone(), value)
    };
    shared.map(row).collect()
}

// Three nodes start with what their realm decided on. A fourth one joins, knows only the settings
// and gets the rights, groups, users and a deleted group from the signed states of the others.
#[test]
fn joined_node_learns() {
    let group_id = Ulid::from_parts(4, 4);
    let (folders, cut) = decided_by([1, 2, 3].map(|number| {
        let folder = OldFolder::new(named_kind(), number);
        // The management node stopped before it heard that the others finished the deletion.
        assert_eq!(folder.add_deleted(number != 1), group_id);
        assert_eq!(folder.run(false).unwrap().problems, Vec::<String>::new());
        states_of(folder)
    }));
    let (kind, runtime) = (named_kind(), Runtime::new().unwrap());
    let (mut nodes, mut realm) = (Vec::new(), None);
    let mut roots: Vec<PathBuf> = folders
        .iter()
        .map(|(folder, _)| folder.to.clone())
        .collect();
    let read_only = OpenOptions::new().read_only(true);
    let (signer, _) = realm_key(&open_stopped(&roots[0], read_only).unwrap()).unwrap();
    for root in &roots {
        let request = TakeRequest {
            database_path: root.clone(),
            cut: cut.clone(),
        };
        runtime.block_on(take(&request)).unwrap();
        let rows = node_rows(root);
        let state = &rows[&(NODE_STATE_KEYSPACE.to_string(), NODE_STATE_KEY.to_vec())];
        let state: PersistedNodeState = decode(state).unwrap();
        let secret = iroh::SecretKey::from_bytes(&state.net_secret_key);
        nodes.push(Peer::open(root, kind, secret, state.realm_id));
        realm = Some(state.realm_id);
    }
    let realm = realm.unwrap();
    meet(&nodes, realm);
    nodes.iter().for_each(Peer::wait_delivered);

    let secret = iroh::SecretKey::from_bytes(&[9; 32]);
    let config = stored_config(&nodes[0].rows(), realm);
    let is_management =
        |node: &&Peer| config.node_kind(&node.net.node_id()) == Some(&RealmNodeKind::Management);
    let management = nodes.iter().find(is_management).unwrap();
    // The groups and users have shards of their own.
    let decided = RealmCut::open(&cut).unwrap().events.into_iter();
    let documents = decided.map(|event| event.payload.sync_target());
    let shards = documents.filter(DocumentTarget::uses_shard_topic);
    let shards = shards.map(|target| target_placement_ref(&config, &target, Default::default()));
    let (strategies, shards): (BTreeSet<_>, BTreeSet<_>) = shards
        .map(|placed| (placed.strategy_id, placed.shard))
        .unzip();
    let [strategy_id] = Vec::from_iter(strategies)[..] else {
        panic!("one strategy places them");
    };
    let shards = (strategy_id, Vec::from_iter(shards));
    let change = admit(management, secret.public(), realm, shards);
    let settings = reducer_state_key(&AdminDocumentTarget::RealmConfig { realm_id: realm });
    let mut rows = management.rows();
    rows.retain(|(space, key), _| {
        space == REALM_CONFIG_KEYSPACE || space == DOCUMENT_STATE_KEYSPACE && *key == settings[..]
    });
    // Its ticket leaves out the group that was deleted before the realm left its history behind.
    let NodeCapabilities::Management {
        realm_signing_key, ..
    } = signer
    else {
        panic!("the first node manages the realm");
    };
    let ticket = IssueSyncOperation::new(IssueSyncInput {
        realm_signing_key,
        realm_id: realm,
        node_id: secret.public(),
        issuer_node_id: management.net.node_id(),
        now: 100,
        ttl_secs: 300,
    });
    let ticket = (management.runtime).block_on(drive(ticket, management.context.as_ref()));
    let install = InstallOnboardingOperation::new(&ticket.unwrap(), realm, secret.public(), 100);
    roots.push(roots[0].with_file_name("joined"));
    write_rows(&roots[3], kind, &rows);
    let joined = Peer::open(&roots[3], kind, secret, realm);
    (joined
        .runtime
        .block_on(drive(install, joined.context.as_ref())))
    .unwrap();
    nodes.push(joined);
    meet(&nodes, realm);
    hand_over(&nodes, realm, change);
    // The settings go on changing while the shards move.
    let settled = |rows: &NodeRows| {
        let mut rows = shared(rows);
        rows.retain(|(space, key), _| space != REALM_CONFIG_KEYSPACE && *key != settings[..]);
        rows
    };
    wait_until(|| {
        let [held, learnt] = [&nodes[0], &nodes[3]].map(|node| settled(&node.rows()));
        let open = held.keys().chain(learnt.keys());
        let open = open.filter(|row| held.get(*row) != learnt.get(*row));
        let open: BTreeSet<_> = open.map(|(space, _)| space).collect();
        (!open.is_empty()).then(|| format!("{open:?} differ"))
    });
    let deleted = (
        GROUP_DELETE_KEYSPACE.to_string(),
        group_id.to_bytes().to_vec(),
    );
    let deleted = GroupDeleteRecord::from_bytes(&nodes[3].rows()[&deleted]).unwrap();
    assert_eq!(deleted.phase, GroupDeletePhase::Deleted);
    for (node, root) in nodes.into_iter().zip(&roots) {
        node.stop(root, kind);
    }
}
