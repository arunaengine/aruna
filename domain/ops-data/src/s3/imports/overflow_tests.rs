//! Tests provider bucket limits: setting and clearing them, opening the next bucket and races.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::*;
use crate::s3::imports::ListImportsOperation;
use aruna_core::calls::ChildOutcome;
use aruna_core::effects::{Effect, StorageEffect};
use aruna_core::errors::BlobError;
use aruna_core::events::Event;
use aruna_core::id_mint::run_entropy;
use aruna_core::operation::{SubOperation, boxed_suboperation};
use aruna_core::structs::storage::backend_import::{DEFAULT_PATTERN, ExternalObject, object_key};
use aruna_core::structs::storage::discovery::{DiscoveryRule, DiscoveryRules};
use aruna_core::structs::storage::format::Compression;
use aruna_core::structs::storage::group_backend::GroupBackendKind;
use aruna_core::structs::storage::overflow::OPEN_RETRY_MS;
use aruna_core::structs::storage::routing::{RoutingTarget, StorageRoutingRule};
use aruna_ops_identity::groups::backends::record_writes;
use aruna_runner::testing::{read_value, write_entries};
use aruna_storage::storage::handle::StorageHandle;
use aruna_storage::storage::memory::MemoryStorage;
use std::collections::BTreeMap;
use std::pin::Pin;

const NOW_MS: u64 = 1_790_000_000_000;
const BUCKET: &str = "genes";
const GROUP: Ulid = Ulid::from_parts(1, 1);
const FIRST: Ulid = Ulid::from_parts(2, 2);
const BACKEND: Ulid = Ulid::from_parts(3, 3);
const OTHER: Ulid = Ulid::from_parts(4, 4);

type Row = (&'static str, Key, Value);

/// A row and its new value, `None` deletes it.
type Change = (&'static str, Key, Option<Value>);

type Running<'a> = Pin<Box<dyn Future<Output = Event> + 'a>>;

/// A store, and a provider whose buckets hold a number of files each.
struct World {
    storage: StorageHandle,
    provider: BTreeMap<String, usize>,
    /// The provider gives no access to this bucket.
    refused: Option<String>,
    /// The provider's error text for each listing.
    unlisted: Option<String>,
    /// The provider buckets asked for, in order.
    asked: Vec<String>,
    /// What another writer changes while the provider looks for a bucket.
    meanwhile: Vec<Change>,
    runs: u32,
}

impl World {
    /// Bucket `genes`, linked 1:1 to provider bucket `lab`, which holds `files` files.
    async fn new(files: usize) -> Self {
        let mut world = Self {
            storage: MemoryStorage::open(),
            provider: BTreeMap::new(),
            refused: None,
            unlisted: None,
            asked: Vec::new(),
            meanwhile: Vec::new(),
            runs: 0,
        };
        world.add_bucket(FIRST, (BUCKET, "lab"), files).await;
        world.write(record_writes(&storage(&[])).unwrap()).await;
        world
    }

    async fn write(&self, rows: Vec<Row>) {
        write_entries(&self.storage, rows).await;
    }

    async fn add_bucket(&mut self, id: Ulid, (bucket, provider): (&str, &str), files: usize) {
        let rule = link(id, bucket, provider);
        let name = bucket.as_bytes().to_vec().into();
        let mut rows = vec![rule_row(&rule), (S3_BUCKET_KEYSPACE, name, bucket_info())];
        rows.extend((0..files).map(|file| file_row(id, &format!("{provider}/{file}"))));
        self.write(rows).await;
        self.provider.insert(provider.to_string(), files);
    }

    async fn run<O>(&mut self, operation: O) -> Result<O::Output, O::Error>
    where
        O: Operation + 'static,
        O::Output: PartialEq + 'static,
        O::Error: 'static,
    {
        let run = boxed_suboperation(operation, |result| Event::Child(ChildOutcome::new(result)));
        match self.finish(run).await {
            Event::Child(outcome) => outcome.take().expect("the outcome of the run"),
            other => panic!("unexpected end: {other:?}"),
        }
    }

    /// Runs `run` to its end like the runner, with the children it starts.
    fn finish(&mut self, mut run: Box<dyn SubOperation>) -> Running<'_> {
        Box::pin(async move {
            self.runs += 1;
            run.stamp(NOW_MS);
            run.seed(run_entropy(1, self.runs));
            let mut effects: VecDeque<Effect> = run.start().into_iter().collect();
            while let Some(effect) = effects.pop_front() {
                let event = match effect {
                    Effect::Storage(effect) => self.storage.send_storage_effect(effect).await,
                    Effect::Blob(effect) => Event::blob(self.answer(*effect).await),
                    Effect::SubOperation(child) => self.finish(child).await,
                    Effect::Delay(_) => Event::Delayed,
                    other => panic!("unexpected effect: {other:?}"),
                };
                if !run.is_complete() {
                    effects.extend(run.step(event));
                }
            }
            run.finalize()
        })
    }

    async fn answer(&mut self, effect: BlobEffect) -> BlobEvent {
        match effect {
            BlobEffect::EnsureBucket { bucket, .. } => {
                self.asked.push(bucket.clone());
                for (key_space, key, value) in std::mem::take(&mut self.meanwhile) {
                    self.change(key_space, key, value).await;
                }
                if self.refused.as_ref() == Some(&bucket) {
                    let text = "No access to the bucket.".to_string();
                    return BlobEvent::Error(BlobError::WriteError(text));
                }
                let created = !self.provider.contains_key(&bucket);
                self.provider.entry(bucket).or_default();
                BlobEvent::BucketReady { created }
            }
            BlobEffect::ListExternal { prefix, limit, .. } => {
                if let Some(text) = self.unlisted.clone() {
                    return BlobEvent::Error(BlobError::ListError(text));
                }
                let files = self.provider.get(prefix.trim_end_matches('/'));
                let files = files.copied().unwrap_or_default().min(limit);
                let objects = (0..files).map(|file| ExternalObject {
                    key: format!("{prefix}{file}"),
                    size: 10,
                    etag: None,
                    modified_ms: None,
                });
                BlobEvent::ExternalListed {
                    objects: objects.collect(),
                    next: None,
                }
            }
            other => panic!("unexpected blob effect: {other:?}"),
        }
    }

    async fn change(&self, key_space: &'static str, key: Key, value: Option<Value>) {
        let txn_id = None;
        let effect = match value {
            Some(value) => StorageEffect::Write {
                key_space,
                key,
                value,
                txn_id,
            },
            None => StorageEffect::Delete {
                key_space,
                key,
                txn_id,
            },
        };
        self.storage.send_storage_effect(effect).await;
    }

    async fn set(&mut self, limits: Option<BucketLimits>) -> Result<(), ImportRuleError> {
        let now = UNIX_EPOCH + Duration::from_millis(NOW_MS);
        let set = SetOverflowOperation::new(GROUP, BUCKET.to_string(), limits, now);
        self.run(set).await
    }

    async fn open_next(&mut self) -> bool {
        let now = UNIX_EPOCH + Duration::from_millis(NOW_MS);
        let open = OpenNextOperation::new(GROUP, BUCKET.to_string(), now);
        self.run(open).await.unwrap()
    }

    async fn status(&mut self, bucket: &str) -> OverflowStatus {
        let read = ReadOverflowOperation::new(GROUP, bucket.to_string());
        self.run(read).await.unwrap()
    }

    async fn rules(&mut self) -> Vec<BackendImport> {
        self.run(ListImportsOperation::new(GROUP)).await.unwrap()
    }

    async fn stored(&self, key_space: &'static str, key: Key) -> Option<Value> {
        read_value(&self.storage, key_space, key.to_vec()).await
    }

    async fn overflow(&self) -> Option<BucketOverflow> {
        let key = overflow_key(GROUP, BUCKET);
        overflow_row(self.stored(BUCKET_OVERFLOW_KEYSPACE, key).await).unwrap()
    }

    async fn count(&self, import_id: Ulid) -> Option<u64> {
        let key = count_key(import_id);
        let value = self.stored(IMPORT_COUNT_KEYSPACE, key).await?;
        Some(BucketCounters::from_bytes(&value).unwrap().objects)
    }

    async fn storage_state(&self, bucket: &str) -> Option<String> {
        let value = self.stored(STORAGE_BACKEND_KEYSPACE, backend_key(BACKEND));
        let record = GroupStorage::from_bytes(&value.await.unwrap()).unwrap();
        record.bucket_state(bucket).map(str::to_string)
    }
}

fn link(import_id: Ulid, bucket: &str, provider: &str) -> BackendImport {
    let rule = BackendImport {
        import_id,
        backend_prefix: format!("{provider}/"),
        bucket: bucket.to_string(),
        schedule: Some("0 3 * * *".to_string()),
        write_pattern: PLAIN_PATTERN.to_string(),
        ..crate::testing::import_rule()
    };
    assert_eq!((rule.group_id, rule.backend_id), (GROUP, BACKEND));
    assert_eq!(rule.mapped_bucket(), Some(provider));
    rule
}

fn rule_row(rule: &BackendImport) -> Row {
    let value = rule.to_bytes().unwrap().into();
    (BACKEND_IMPORT_KEYSPACE, rule.key(), value)
}

/// A file of 10 bytes that the rule records.
fn file_row(import_id: Ulid, path: &str) -> Row {
    let file = ImportedObject::written(Ulid::from_parts(9, 9), path.to_string(), 10, None);
    let value = file.to_bytes().unwrap().into();
    (IMPORTED_OBJECT_KEYSPACE, object_key(import_id, path), value)
}

fn bucket_info() -> Value {
    let info = BucketInfo {
        group_id: GROUP,
        created_at: UNIX_EPOCH,
        created_by: Default::default(),
        cors_configuration: None,
        storage_routing: vec![StorageRoutingRule {
            key_prefix: String::new(),
            exact: false,
            target: RoutingTarget::Backend(BackendRef::Group(BACKEND)),
        }],
        placement_policies: Vec::new(),
        placement_policy_generation: 0,
        compression: Compression::Off,
        distribution: None,
    };
    info.to_bytes().unwrap().into()
}

/// An S3 storage without a fixed bucket, plus the entries of `config`.
fn storage(config: &[(&str, &str)]) -> GroupStorage {
    let endpoint = [("endpoint", "https://s3.example.test")];
    let config = endpoint.iter().chain(config);
    GroupStorage {
        backend_id: BACKEND,
        group_id: GROUP,
        name: "tenant".to_string(),
        kind: GroupBackendKind::S3,
        public_config: config
            .map(|(key, value)| (key.to_string(), value.to_string()))
            .collect(),
        created_at: UNIX_EPOCH,
        updated_at: UNIX_EPOCH,
        created_by: Default::default(),
        disabled: false,
        cleanup: Default::default(),
    }
}

fn files(max_objects: u64) -> Option<BucketLimits> {
    Some(BucketLimits {
        max_objects: Some(max_objects),
        max_bytes: None,
    })
}

fn limits_row(bucket: &str, limits: Option<BucketLimits>, open: Ulid) -> Row {
    let row = BucketOverflow {
        limits,
        open,
        failure: None,
    };
    overflow_write(GROUP, bucket, &row).unwrap()
}

fn counts_row(import_id: Ulid, objects: u64) -> Row {
    let counts = BucketCounters {
        objects,
        ..Default::default()
    };
    let value = counts.to_bytes().unwrap().into();
    (IMPORT_COUNT_KEYSPACE, count_key(import_id), value)
}

/// Each provider bucket with its files and whether it takes new ones.
fn shown(status: &OverflowStatus) -> Vec<(&str, u64, bool)> {
    let buckets = status.buckets.iter();
    buckets
        .map(|found| (found.bucket.as_str(), found.objects, found.open))
        .collect()
}

