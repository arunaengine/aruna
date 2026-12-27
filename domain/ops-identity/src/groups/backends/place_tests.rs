//! Tests that a place at a provider is connected once: servers ask each other over memory stores.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::*;
use crate::document_repository::GetConfigError;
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
    /// Its answers get lost on their way.
    lost: bool,
}

/// The servers of a realm, each with a store of its own.
struct Realm {
    servers: Vec<Server>,
    runs: u32,
    /// The buckets the provider was asked to find or create.
    ensured: Vec<String>,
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

/// A storage without a fixed bucket.
fn split(id: u128) -> GroupStorage {
    let mut record = storage(id, "");
    record.public_config.remove("bucket");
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
                lost: false,
            }
        });
        let realm = Self {
            servers: servers.collect(),
            runs: 0,
            ensured: Vec::new(),
            meanwhile: Vec::new(),
        };
        realm.configure(&[]).await;
        realm
    }

    /// Stores the realm config on every server, without the servers `left`.
    async fn configure(&self, left: &[usize]) {
        for at in 0..self.servers.len() {
            self.configure_one(at, left).await;
        }
    }

    async fn configure_one(&self, to: usize, left: &[usize]) {
        let mut config = RealmConfigDocument::default_for_realm(REALM, Vec::new());
        for (at, server) in self.servers.iter().enumerate() {
            if !left.contains(&at) && server.node != node(99) {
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
        let key = REALM.as_bytes().to_vec().into();
        let value = config.to_bytes(&actor).unwrap().into();
        let row = (REALM_CONFIG_KEYSPACE, key, value);
        write_entries(&self.servers[to].storage, vec![row]).await;
    }

    async fn put(&self, at: usize, record: &GroupStorage) {
        write_entries(&self.servers[at].storage, record_writes(record).unwrap()).await;
    }

    async fn take(&self, at: usize, record: &GroupStorage) {
        for (key_space, key) in self.rows(record) {
            self.delete(at, key_space, key).await;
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

    /// What saving a link to `bucket` or making it the default does before anything is stored.
    async fn link(&mut self, at: usize, to: &GroupStorage, bucket: &str) -> Result<(), String> {
        let ensure = Some(BlobEffect::EnsureBucket {
            backend: BackendRef::Group(to.backend_id),
            bucket: bucket.to_string(),
            unused: false,
        });
        let connect = self.run(at, ConnectBucketOperation { ensure }).await;
        match connect.unwrap().into_blob() {
            Ok(BlobEvent::BucketReady { created: true, .. }) => Ok(()),
            Ok(BlobEvent::Error(error)) => Err(error.reason()),
            other => panic!("unexpected answer: {other:?}"),
        }
    }

    /// Stores the link itself, and its bucket among those of the storage.
    async fn save(&self, at: usize, to: &GroupStorage, bucket: &str) -> BackendImport {
        let rule = BackendImport {
            import_id: Ulid::from_parts(3, 3),
            group_id: to.group_id,
            backend_id: to.backend_id,
            backend_prefix: format!("{bucket}/raw/"),
            bucket: "genes".to_string(),
            key_prefix: String::new(),
            schedule: None,
            created_by: Default::default(),
            created_at: SystemTime::UNIX_EPOCH,
            updated_at: SystemTime::UNIX_EPOCH,
            last_job: None,
            last_started_ms: None,
            write_backend_id: None,
            write_prefix: None,
            write_pattern: "{name}".to_string(),
        };
        let row = (rule.key(), rule.to_bytes().unwrap().into());
        let store = &self.servers[at].storage;
        write_entries(store, vec![(BACKEND_IMPORT_KEYSPACE, row.0, row.1)]).await;
        let mut record = self.get(at, to).await.unwrap();
        let state = (format!("bucket:{bucket}"), "created".to_string());
        record.public_config.extend([state]);
        self.put(at, &record).await;
        rule
    }

    async fn delete(&self, at: usize, key_space: KeySpace, key: Key) {
        let effect = StorageEffect::Delete {
            key_space,
            key,
            txn_id: None,
        };
        self.servers[at].storage.send_storage_effect(effect).await;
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
            Effect::Blob(effect) => Event::blob(match *effect {
                BlobEffect::EnsureBucket { bucket, .. } => {
                    self.ensured.push(bucket);
                    let (created, used) = (true, false);
                    BlobEvent::BucketReady { created, used }
                }
                _ => BlobEvent::GroupBackendChecked,
            }),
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
        let Ok(Message::AskPlaces { asks, servers }) = decode_message(frame) else {
            panic!("only places are asked for");
        };
        // What a server asks about is written down there before.
        for ask in &asks {
            let key = backend_key(ask.backend_id).to_vec();
            let store = &self.servers[from].storage;
            let row = read_value(store, STORAGE_BACKEND_KEYSPACE, key).await;
            let stored = GroupStorage::from_bytes(&row.unwrap()).unwrap();
            assert!(
                stored
                    .places()
                    .into_values()
                    .any(|(place, _)| place == ask.place)
            );
        }
        let from = self.servers[from].node;
        let answer = AnswerPlacesOperation::new(REALM, from, asks, servers);
        let answer = self.run(to, answer).await.unwrap();
        // No answer tells anything about the storage of another group.
        let bytes = encode_message(&answer).unwrap();
        for word in ["secret", "data", "example"] {
            let found = bytes
                .windows(word.len())
                .any(|part| part == word.as_bytes());
            assert!(!found, "{word}");
        }
        if self.servers[to].lost {
            return Err(PeerRequestError::TimedOut);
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
async fn unknown_server_counts() {
    // Server 0 comes from a backup and does not know server 2 yet, which has the folder by now.
    // Server 1 says so, or is off until server 0 has heard of it itself.
    for silent in [false, true] {
        let mut realm = Realm::new(3).await;
        realm.configure_one(0, &[2]).await;
        let (restored, newer) = (storage(1, "raw"), fresh(2, "raw"));
        realm.put(0, &restored).await;
        realm.put(2, &newer).await;
        realm.servers[1].silent = silent;
        realm.pass(0).await;
        assert!(!realm.state(0, &restored).await.confirmed());
        realm.servers[1].silent = false;
        realm.configure(&[]).await;
        realm.pass(0).await;
        let restored = realm.get(0, &restored).await.unwrap();
        assert_eq!(restored.may_delete("a"), None, "{silent}");
        assert!(
            restored
                .place_notice()
                .unwrap()
                .starts_with("Shares a folder")
        );
    }
}

#[tokio::test]
async fn lost_refusal_holds() {
    // The refusal of server 0 gets lost, so server 1 connects the folder. Server 0 deletes nothing
    // from that moment until the other connection is gone.
    let mut realm = Realm::new(2).await;
    let first = realm.connect(0, "raw").await.unwrap();
    realm.servers[0].lost = true;
    let second = realm.connect(1, "raw").await.unwrap();
    let held = realm.get(0, &first).await.unwrap();
    assert_eq!(held.may_delete("a"), Some(false));
    realm.servers[0].lost = false;
    realm.pass(1).await;
    assert!(realm.get(1, &second).await.unwrap().disabled);
    realm.take(1, &second).await;
    realm.pass(0).await;
    let held = realm.get(0, &first).await.unwrap();
    assert!(!held.disabled && held.may_delete("a") == Some(true));
    // One that was refused is forgotten the same way.
    assert!(realm.connect(1, "raw").await.is_err());
    realm.pass(0).await;
    let held = realm.get(0, &first).await.unwrap();
    assert_eq!(held.may_delete("a"), Some(true));
}

#[tokio::test]
async fn reads_storages_first() {
    // A link that is saved between two reads is seen, or its storage counts as changed.
    let realm = Realm::new(1).await;
    let key = REALM.as_bytes().to_vec();
    let config = read_value(&realm.servers[0].storage, REALM_CONFIG_KEYSPACE, key).await;
    let config = RealmConfigDocument::from_bytes(&config.unwrap()).unwrap();
    let config: Result<_, GetConfigError> = Ok(config);
    let mut run = AskPlacesOperation::new(None);
    run.local = Some((node(1), REALM));
    run.step = AskStep::Config;
    let mut turn = run.next(IoResult::Child(ChildOutcome::new(config)));
    let mut read = Vec::new();
    while let Ok(Next::Call(IoCall::Page { space, .. })) = turn {
        read.push(space);
        let rows = Vec::new();
        turn = run.next(IoResult::Page { rows, next: None });
    }
    let links = [BACKEND_IMPORT_KEYSPACE, IMPORT_REMOVAL_KEYSPACE];
    assert_eq!(
        read,
        [[STORAGE_BACKEND_KEYSPACE].as_slice(), &links].concat()
    );
}

#[tokio::test]
async fn refuses_strangers() {
    // Neither a removed server nor one of another realm gets an answer.
    let mut realm = Realm::new(2).await;
    realm.configure(&[1]).await;
    for peer in [node(2), node(50)] {
        let answer = AnswerPlacesOperation::new(REALM, peer, Vec::new(), BTreeSet::new());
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
    // Links of the older one still show files there, so nothing is deleted until it is gone.
    for deletes in [None, Some(true)] {
        let young = realm.get(1, &young).await.unwrap();
        assert!(!young.disabled && young.may_delete("a") == deletes);
        realm.take(0, &old).await;
        realm.pass(1).await;
    }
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
        let kept = realm.get(0, &old).await.unwrap();
        assert!(!kept.disabled && kept.may_delete("a").is_none());
        let young = realm.get(1, &young).await.unwrap();
        assert!(young.disabled && young.may_delete("a").is_none());
        assert!(young.place_notice().unwrap().contains("already in use"));
        realm.take(1, &young).await;
        realm.pass(0).await;
        let kept = realm.get(0, &old).await.unwrap();
        assert_eq!(kept.may_delete("a"), Some(true));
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
        let ask = AskPlacesOperation::new(Some((record.backend_id, String::new())));
        assert_eq!(realm.run(at, ask).await, Ok(true));
        assert!(!realm.state(at, record).await.confirmed());
    }
}

#[tokio::test]
async fn old_pair_works() {
    // Neither has an entry about its place. Both go on working and delete nothing for good. The
    // younger one does once the older one is gone.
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
        assert!(!kept.disabled && kept.may_delete("a").is_none());
        assert!(kept.place_notice().unwrap().starts_with("Shares a folder"));
        let first = realm.get(0, &old).await.unwrap();
        assert!(!first.disabled && first.may_delete("a").is_none());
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

#[tokio::test]
async fn refuses_connected_bucket() {
    // A link or default rule never takes the bucket of another storage, on this server or
    // another one. Nothing of the try stays, neither here nor at the provider.
    let mut realm = Realm::new(3).await;
    let fixed = realm.connect(0, "raw").await.unwrap();
    let (near, far) = (split(11), split(12));
    realm.put(0, &near).await;
    realm.put(1, &far).await;
    for (at, record) in [(0, &near), (1, &far)] {
        let refused = realm.link(at, record, "data").await.unwrap_err();
        for word in ["secret", "data", "example"] {
            assert!(!refused.contains(word), "{refused}");
        }
        assert_eq!(realm.get(at, record).await.as_ref(), Some(record));
    }
    assert!(realm.ensured.is_empty());
    // A free one connects, and a further link of the same storage to it is no conflict.
    for _ in 0..2 {
        assert_eq!(realm.link(1, &far, "lab").await, Ok(()));
        realm.save(1, &far, "lab").await;
    }
    let far = realm.get(1, &far).await.unwrap();
    assert_eq!(far.may_delete("lab/raw/a.csv"), Some(true));
    assert!(realm.link(0, &near, "lab").await.is_err());
    assert!(realm.state(0, &fixed).await.confirmed());
}

#[tokio::test]
async fn silent_server_links() {
    // The link works at once and is confirmed when the silent server is back.
    let mut realm = Realm::new(2).await;
    realm.servers[1].silent = true;
    let record = split(11);
    realm.put(0, &record).await;
    assert_eq!(realm.link(0, &record, "lab").await, Ok(()));
    realm.save(0, &record, "lab").await;
    for (silent, deletes) in [(true, false), (false, true)] {
        realm.servers[1].silent = silent;
        realm.pass(0).await;
        let stored = realm.get(0, &record).await.unwrap();
        assert_eq!(stored.may_delete("lab/raw/a.csv"), Some(deletes));
    }
}

#[tokio::test]
async fn other_link_keeps() {
    // Server 0 linked a bucket of server 1 while nobody answered. It hears of the overlap, and that
    // it does not know every server. A link to another bucket then leaves the first one alone.
    let mut realm = Realm::new(4).await;
    let (owner, late) = (split(11), split(12));
    realm.put(1, &owner).await;
    realm.link(1, &owner, "lab").await.unwrap();
    realm.save(1, &owner, "lab").await;
    realm.put(0, &late).await;
    (realm.servers[1].silent, realm.servers[2].silent) = (true, true);
    realm.link(0, &late, "lab").await.unwrap();
    realm.save(0, &late, "lab").await;
    (realm.servers[1].silent, realm.servers[2].silent) = (false, false);
    realm.configure_one(0, &[3]).await;
    realm.pass(0).await;
    assert_eq!(realm.link(0, &late, "raw").await, Ok(()));
    let late = realm.get(0, &late).await.unwrap();
    assert!(late.places().contains_key("lab"));
    assert_eq!(late.may_delete("lab/raw/a.csv"), None);
    realm.pass(1).await;
    let owner = realm.get(1, &owner).await.unwrap();
    assert_eq!(owner.may_delete("lab/raw/a.csv"), None);
}

#[tokio::test]
async fn each_try_counts() {
    // An answer after the first try may still be on its way when the second one is refused.
    let mut realm = Realm::new(2).await;
    let first = realm.connect(0, "raw").await.unwrap();
    let asks = vec![PlaceAsk {
        place: first.places().remove("").unwrap().0,
        backend_id: Ulid::from_parts(NOW_MS, 5),
        connecting: true,
    }];
    let mut rounds = Vec::new();
    for _ in 0..2 {
        let servers = [node(1), node(2)].into();
        let answer = AnswerPlacesOperation::new(REALM, node(2), asks.clone(), servers);
        realm.run(0, answer).await.unwrap();
        rounds.push(realm.state(0, &first).await.round);
    }
    assert!(rounds[0] < rounds[1]);
}

#[tokio::test]
async fn last_link_frees() {
    let mut realm = Realm::new(2).await;
    let (first, second) = (split(11), split(12));
    realm.put(0, &first).await;
    realm.put(1, &second).await;
    // A bucket of the default rule holds Aruna's own files, so it stays with its storage.
    realm.link(0, &first, "own").await.unwrap();
    let mut record = realm.get(0, &first).await.unwrap();
    let layout = ("layout:own".to_string(), "true".to_string());
    record.public_config.extend([layout]);
    realm.put(0, &record).await;
    realm.link(0, &first, "lab").await.unwrap();
    let rule = realm.save(0, &first, "lab").await;
    let mark: Key = rule.import_id.to_bytes().to_vec().into();
    // Neither a link in use nor one whose removal still runs gives its bucket away.
    realm.pass(0).await;
    assert!(realm.link(1, &second, "lab").await.is_err());
    let row = (IMPORT_REMOVAL_KEYSPACE, mark.clone(), Vec::new().into());
    write_entries(&realm.servers[0].storage, vec![row]).await;
    realm.delete(0, BACKEND_IMPORT_KEYSPACE, rule.key()).await;
    realm.pass(0).await;
    assert!(realm.link(1, &second, "lab").await.is_err());
    realm.delete(0, IMPORT_REMOVAL_KEYSPACE, mark).await;
    realm.pass(0).await;
    assert_eq!(realm.link(1, &second, "lab").await, Ok(()));
    assert!(realm.link(1, &second, "own").await.is_err());
    // A file that still waits there is no longer this storage's to delete.
    let left = realm.get(0, &first).await.unwrap();
    assert_eq!(left.may_delete("lab/raw/a.csv"), None);
    assert_eq!(left.bucket_state("lab"), None);
}

#[tokio::test]
async fn computers_ask_too() {
    // No server asks a personal computer, so it gives way to every server, also as the older one,
    // and never deletes for good.
    let mut realm = Realm::new(2).await;
    let storage_handle = MemoryStorage::open();
    storage_handle.open_vault(NodeVaultKey::random());
    realm.servers.push(Server {
        node: node(99),
        storage: storage_handle,
        silent: false,
        lost: false,
    });
    realm.configure(&[]).await;
    let own = realm.connect(2, "own").await.unwrap();
    assert_eq!(own.may_delete("a.csv"), None);
    assert!(own.place_notice().unwrap().contains("personal computer"));
    assert!(realm.connect(2, "own/2026").await.is_err());
    let (old, younger) = (storage(1, "raw"), fresh(2, "raw"));
    realm.put(2, &old).await;
    realm.put(1, &younger).await;
    realm.pass(2).await;
    realm.pass(1).await;
    realm.pass(2).await;
    let old = realm.get(2, &old).await.unwrap();
    assert!(!old.disabled && old.may_delete("a.csv").is_none());
    assert!(realm.state(1, &younger).await.confirmed());
    assert!(realm.connect(2, "raw/2026").await.is_err());
}
