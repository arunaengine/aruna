//! Tests that a place at a provider is connected once: servers ask each other over memory stores.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::*;
use crate::groups::backends::create::{
    CreateBackendError, CreateBackendInput, CreateBackendOperation,
};
use crate::groups::backends::{backend_key, index_key};
use aruna_core::effects::StorageEffect;
use aruna_core::events::{BlobEvent, MetadataAnswer, PeerRequestError, StorageEvent};
use aruna_core::id_mint::run_entropy;
use aruna_core::keyspaces::{BACKEND_INDEX_KEYSPACE, REALM_CONFIG_KEYSPACE};
use aruna_core::metadata::MetadataError;
use aruna_core::metadata::protocol::decode_message;
use aruna_core::node::vault::NodeVaultKey;
use aruna_core::operation::{SubOperation, boxed_suboperation};
use aruna_core::structs::identity::auth::Actor;
use aruna_core::structs::identity::realm::{RealmConfigDocument, RealmNodeKind};
use aruna_core::structs::storage::cleanup::CleanupStrategy;
use aruna_core::structs::storage::group_backend::GroupBackendKind;
use aruna_core::structs::storage::place::PlaceState;
use aruna_runner::testing::{read_value, write_entries};
use aruna_storage::storage::handle::StorageHandle;
use aruna_storage::storage::memory::MemoryStorage;
use std::collections::{HashMap, VecDeque};
use std::pin::Pin;
use std::time::SystemTime;

const NOW_MS: u64 = 1_790_000_000_000;
const REALM: RealmId = RealmId([9; 32]);

type Running<'a> = Pin<Box<dyn Future<Output = Event> + Send + 'a>>;

struct Server {
    node: NodeId,
    storage: StorageHandle,
    /// It gives no answer, as when it is off or runs an older version.
    silent: bool,
}

/// The servers of a realm, each with a store of its own.
struct Realm {
    servers: Vec<Server>,
    runs: u32,
    /// What happens on a server while the questions of a run are on their way.
    meanwhile: Vec<(usize, GroupStorage)>,
}

fn node(seed: u8) -> NodeId {
    iroh::SecretKey::from_bytes(&[seed; 32]).public()
}

/// A storage in `folder` of the bucket `data`; `id` orders the storages by their age.
fn storage(id: u128, folder: &str) -> GroupStorage {
    GroupStorage {
        backend_id: Ulid::from_parts(NOW_MS, id),
        group_id: Ulid::from_parts(1, id),
        name: "secret name".to_string(),
        kind: GroupBackendKind::S3,
        public_config: settings(folder),
        created_at: SystemTime::UNIX_EPOCH,
        updated_at: SystemTime::UNIX_EPOCH,
        created_by: aruna_core::user::id::UserId::default(),
        disabled: false,
        cleanup: CleanupStrategy::Retain,
    }
}

/// A storage registered by this version whose servers were not asked yet.
fn fresh(id: u128, folder: &str) -> GroupStorage {
    let mut record = storage(id, folder);
    record.set_place("", &PlaceState::default());
    record
}

fn settings(folder: &str) -> HashMap<String, String> {
    let settings = [
        ("endpoint", "https://s3.example.com/"),
        ("bucket", "data"),
        ("root", folder),
    ];
    let set = settings.into_iter().filter(|(_, value)| !value.is_empty());
    set.map(|(key, value)| (key.to_string(), value.to_string()))
        .collect()
}

impl Realm {
    async fn new(servers: u8) -> Self {
        let servers = (1..=servers).map(|seed| {
            let storage = MemoryStorage::open();
            storage.open_vault(NodeVaultKey::random());
            Server {
                node: node(seed),
                storage,
                silent: false,
            }
        });
        let realm = Self {
            servers: servers.collect(),
            runs: 0,
            meanwhile: Vec::new(),
        };
        realm.configure(&[]).await;
        realm
    }

    /// Stores the realm config on every server, without the servers `left`.
    async fn configure(&self, left: &[usize]) {
        let mut config = RealmConfigDocument::default_for_realm(REALM, Vec::new());
        for (at, server) in self.servers.iter().enumerate() {
            if !left.contains(&at) {
                config.ensure_node(server.node, RealmNodeKind::Server);
            }
        }
        let owner = aruna_core::user::id::UserId::default();
        config.ensure_node(node(99), RealmNodeKind::User { owner });
        let actor = Actor {
            node_id: node(1),
            user_id: owner,
            realm_id: REALM,
        };
        for server in &self.servers {
            let key = REALM.as_bytes().to_vec().into();
            let value = config.to_bytes(&actor).unwrap().into();
            write_entries(&server.storage, vec![(REALM_CONFIG_KEYSPACE, key, value)]).await;
        }
    }

    async fn put(&self, at: usize, record: &GroupStorage) {
        write_entries(&self.servers[at].storage, record_writes(record).unwrap()).await;
    }

    async fn take(&self, at: usize, record: &GroupStorage) {
        for (key_space, key) in self.rows(record) {
            let effect = StorageEffect::Delete {
                key_space,
                key,
                txn_id: None,
            };
            self.servers[at].storage.send_storage_effect(effect).await;
        }
    }

    fn rows(&self, record: &GroupStorage) -> [(KeySpace, Key); 2] {
        let id = record.backend_id;
        [
            (STORAGE_BACKEND_KEYSPACE, backend_key(id)),
            (BACKEND_INDEX_KEYSPACE, index_key(record.group_id, id)),
        ]
    }

    /// The stored record, which both rows have to agree on.
    async fn get(&self, at: usize, record: &GroupStorage) -> Option<GroupStorage> {
        let [(space, key), (index, second)] = self.rows(record);
        let storage = &self.servers[at].storage;
        let value = read_value(storage, space, key.to_vec()).await;
        assert_eq!(value, read_value(storage, index, second.to_vec()).await);
        value.map(|value| GroupStorage::from_bytes(&value).unwrap())
    }

    /// How many storages one server has.
    async fn count(&self, at: usize) -> usize {
        let effect = StorageEffect::Iter {
            key_space: BACKEND_INDEX_KEYSPACE,
            prefix: None,
            start: None,
            limit: PAGE,
            txn_id: None,
        };
        match self.servers[at].storage.send_storage_effect(effect).await {
            Event::Storage(StorageEvent::IterResult { values, .. }) => values.len(),
            other => panic!("unexpected event: {other:?}"),
        }
    }

    async fn state(&self, at: usize, record: &GroupStorage) -> PlaceState {
        let stored = self.get(at, record).await.expect("the storage is there");
        stored.places().remove("").expect("it has a place").1
    }

    async fn run<O>(&mut self, at: usize, operation: O) -> Result<O::Output, O::Error>
    where
        O: Operation + 'static,
        O::Output: PartialEq + 'static,
        O::Error: 'static,
    {
        let run = boxed_suboperation(operation, |result| Event::Child(ChildOutcome::new(result)));
        match self.finish(at, run).await {
            Event::Child(outcome) => outcome.take().expect("the outcome of the run"),
            other => panic!("unexpected end: {other:?}"),
        }
    }

    /// The regular pass of one server.
    async fn pass(&mut self, at: usize) {
        let pass = self.run(at, AskPlacesOperation::new(None)).await;
        assert_eq!(pass, Ok(false));
    }

    async fn connect(&mut self, at: usize, folder: &str) -> Result<GroupStorage, String> {
        let input = CreateBackendInput {
            group_id: Ulid::from_parts(1, at as u128),
            created_by: Default::default(),
            name: "secret name".to_string(),
            kind: GroupBackendKind::S3,
            public_config: settings(folder),
            secret_config: ["access_key_id", "secret_access_key"]
                .map(|key| (key.to_string(), "value".to_string()))
                .into(),
            cleanup: CleanupStrategy::Retain,
            import_roots: Default::default(),
            check: None,
        };
        let created = self.run(at, CreateBackendOperation::new(input)).await;
        created.map_err(|error| {
            assert_eq!(error, CreateBackendError::Taken);
            error.to_string()
        })
    }

    /// Runs `run` on one server like the runner, with its children and the servers it asks.
    fn finish(&mut self, at: usize, mut run: Box<dyn SubOperation>) -> Running<'_> {
        Box::pin(async move {
            self.runs += 1;
            run.stamp(NOW_MS);
            run.seed(run_entropy(1, self.runs));
            let mut effects: VecDeque<Effect> = run.start().into_iter().collect();
            while let Some(effect) = effects.pop_front() {
                let event = self.answer(at, effect).await;
                if !run.is_complete() {
                    effects.extend(run.step(event));
                }
            }
            run.finalize()
        })
    }

    async fn answer(&mut self, at: usize, effect: Effect) -> Event {
        match effect {
            Effect::Storage(effect) => self.servers[at].storage.send_storage_effect(effect).await,
            Effect::Blob(_) => Event::blob(BlobEvent::GroupBackendChecked),
            Effect::SubOperation(child) => self.finish(at, child).await,
            Effect::Delay(_) => Event::Delayed,
            Effect::Net(NetEffect::LocalNode) => {
                Event::Net(NetEvent::LocalNode(Some(self.servers[at].node)))
            }
            Effect::Net(NetEffect::LocalRealm) => Event::Net(NetEvent::LocalRealm(Some(REALM))),
            Effect::Net(NetEffect::MetadataRequest(request)) => {
                let result = self.request(at, request.peer, &request.frame).await;
                let peer = request.peer;
                Event::Net(NetEvent::MetadataAnswer(Box::new(MetadataAnswer {
                    peer,
                    elapsed: Duration::ZERO,
                    result,
                })))
            }
            Effect::Group(group) => {
                let mut results = Vec::new();
                for member in group.members {
                    let event = Box::pin(self.answer(at, member)).await;
                    results.push(GroupResult::Done(Box::new(event)));
                }
                for (at, record) in std::mem::take(&mut self.meanwhile) {
                    self.put(at, &record).await;
                    self.pass(at).await;
                }
                Event::Group(GroupEvent::Finished { results })
            }
            other => panic!("unexpected effect: {other:?}"),
        }
    }

    async fn request(
        &mut self,
        from: usize,
        peer: NodeId,
        frame: &[u8],
    ) -> Result<Vec<u8>, PeerRequestError> {
        let to = self.servers.iter().position(|server| server.node == peer);
        let to = to.expect("only servers are asked");
        if self.servers[to].silent {
            let error = MetadataError::Backend("no answer".to_string());
            return Err(PeerRequestError::Failed(error));
        }
        let Ok(Message::AskPlaces { asks }) = decode_message(frame) else {
            panic!("only places are asked for");
        };
        let from = self.servers[from].node;
        let answer = AnswerPlacesOperation::new(REALM, from, asks);
        let answer = self.run(to, answer).await.unwrap();
        // No answer tells anything about the storage of another group.
        let bytes = encode_message(&answer).unwrap();
        for word in ["secret", "data", "example"] {
            let found = bytes
                .windows(word.len())
                .any(|part| part == word.as_bytes());
            assert!(!found, "{word}");
        }
        Ok(bytes)
    }
}

#[tokio::test]
async fn refuses_second_connection() {
    // The same folder, one inside it and one around it are refused on another server and on the
    // same one, and nothing of the refused storage stays.
    let mut realm = Realm::new(3).await;
    let first = realm.connect(0, "raw/2026").await.unwrap();
    assert!(!first.disabled);
    assert!(realm.state(0, &first).await.confirmed());
    for at in [0, 1] {
        for folder in ["raw/2026", "/raw//2026/", "raw", "raw/2026/may", ""] {
            let refused = realm.connect(at, folder).await.unwrap_err();
            for word in ["secret", "data", "example", "raw"] {
                assert!(!refused.contains(word), "{refused}");
            }
        }
    }
    assert_eq!((realm.count(0).await, realm.count(1).await), (1, 0));
}

#[tokio::test]
async fn separate_folders_connect() {
    let mut realm = Realm::new(2).await;
    for (at, folder) in [(0, "a"), (1, "ab"), (0, "b/a"), (1, "b/ab/")] {
        let record = realm.connect(at, folder).await.unwrap();
        assert!(realm.state(at, &record).await.confirmed(), "{folder}");
    }
}

#[tokio::test]
async fn silent_server_delays() {
    // The storage works, but deletes nothing for good until the silent server answered.
    let mut realm = Realm::new(3).await;
    realm.servers[2].silent = true;
    let record = realm.connect(0, "raw").await.unwrap();
    assert!(!record.disabled);
    assert_eq!(record.may_delete("raw/a.csv"), Some(false));
    let notice = record.place_notice().unwrap();
    assert!(notice.contains(&node(3).to_string()) && !notice.contains(&node(2).to_string()));
    realm.pass(0).await;
    assert!(!realm.state(0, &record).await.confirmed());
    realm.servers[2].silent = false;
    realm.pass(0).await;
    let record = realm.get(0, &record).await.unwrap();
    assert_eq!(record.may_delete("raw/a.csv"), Some(true));
    assert_eq!(record.place_notice(), None);
}

#[tokio::test]
async fn removed_server_ignored() {
    let mut realm = Realm::new(3).await;
    realm.servers[2].silent = true;
    let record = realm.connect(0, "raw").await.unwrap();
    realm.configure(&[2]).await;
    realm.pass(0).await;
    assert!(realm.state(0, &record).await.confirmed());
}

#[tokio::test]
async fn refuses_strangers() {
    // Neither a personal computer nor a removed server gets an answer.
    let mut realm = Realm::new(2).await;
    realm.configure(&[1]).await;
    for peer in [node(99), node(2), node(50)] {
        let answer = AnswerPlacesOperation::new(REALM, peer, Vec::new());
        let refused = Err(MetadataReadError::Forbidden);
        let refused = Message::PlacesAnswered { result: refused };
        assert_eq!(realm.run(0, answer).await, Ok(refused));
    }
}

#[tokio::test]
async fn confirmed_one_stays() {
    // The older one was cut off, so the younger one was confirmed after a server left.
    let mut realm = Realm::new(2).await;
    let (old, young) = (fresh(1, "raw"), fresh(2, "raw/2026"));
    realm.put(1, &young).await;
    realm.pass(1).await;
    assert!(realm.state(1, &young).await.confirmed());
    realm.put(0, &old).await;
    realm.pass(0).await;
    assert!(realm.get(0, &old).await.unwrap().disabled);
    let young = realm.get(1, &young).await.unwrap();
    assert!(!young.disabled && young.may_delete("a") == Some(true));
}

#[tokio::test]
async fn older_one_stays() {
    // Both were connected while cut off from each other. Whoever asks first, the younger one is
    // switched off and deletes nothing.
    for first in [0, 1] {
        let mut realm = Realm::new(2).await;
        let (old, young) = (fresh(1, "raw"), fresh(2, "raw"));
        realm.put(0, &old).await;
        realm.put(1, &young).await;
        realm.pass(first).await;
        realm.pass(1 - first).await;
        realm.pass(first).await;
        let old = realm.get(0, &old).await.unwrap();
        assert!(!old.disabled && old.may_delete("a") == Some(true));
        let young = realm.get(1, &young).await.unwrap();
        assert!(young.disabled && young.may_delete("a").is_none());
        assert!(young.place_notice().unwrap().contains("switched off"));
    }
}

#[tokio::test]
async fn late_answer_ignored() {
    // Server 0 has no connection when server 1 asks it. It gets an older one before server 1
    // stores the answers, so the answer it gave must not confirm the younger one.
    let mut realm = Realm::new(2).await;
    let (old, young) = (fresh(1, "raw"), fresh(2, "raw"));
    realm.put(1, &young).await;
    realm.meanwhile = vec![(0, old.clone())];
    realm.pass(1).await;
    assert!(realm.state(0, &old).await.confirmed());
    assert!(!realm.state(1, &young).await.confirmed());
    realm.pass(1).await;
    assert!(realm.get(1, &young).await.unwrap().disabled);
}

#[tokio::test]
async fn both_connect_together() {
    // Two servers stored their new connection before either asked: at least one sees the other.
    let mut realm = Realm::new(2).await;
    let (left, right) = (fresh(1, "raw"), fresh(2, "raw"));
    realm.put(0, &left).await;
    realm.put(1, &right).await;
    for (at, record) in [(0, &left), (1, &right)] {
        let ask = AskPlacesOperation::new(Some(record.backend_id));
        assert_eq!(realm.run(at, ask).await, Ok(true));
        assert!(!realm.state(at, record).await.confirmed());
    }
}

#[tokio::test]
async fn old_pair_works() {
    // Neither has an entry about its place. Both go on working, only the older one deletes for
    // good, and the younger one does once the older one is gone.
    for at in [0, 1] {
        let mut realm = Realm::new(2).await;
        let (old, young) = (storage(1, "raw"), storage(2, "raw"));
        realm.put(0, &old).await;
        realm.put(at, &young).await;
        for _ in 0..2 {
            realm.pass(1).await;
            realm.pass(0).await;
        }
        let kept = realm.get(at, &young).await.unwrap();
        assert!(!kept.disabled && kept.may_delete("a") == Some(false));
        assert!(kept.place_notice().unwrap().contains("one of the two"));
        let first = realm.get(0, &old).await.unwrap();
        assert!(!first.disabled && first.may_delete("a") == Some(true));
        realm.take(0, &old).await;
        realm.pass(at).await;
        assert!(realm.state(at, &young).await.confirmed());
        assert!(realm.connect(1, "raw").await.is_err());
    }
}

#[tokio::test]
async fn removal_frees_place() {
    let mut realm = Realm::new(2).await;
    let record = realm.connect(0, "raw").await.unwrap();
    assert!(realm.connect(1, "raw").await.is_err());
    realm.take(0, &record).await;
    assert!(realm.connect(1, "raw").await.is_ok());
}
