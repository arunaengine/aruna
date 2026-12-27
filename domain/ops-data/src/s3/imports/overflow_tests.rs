//! Tests provider bucket limits: setting and clearing them, opening the next bucket and races.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::*;
use crate::s3::imports::ListImportsOperation;
use aruna_core::calls::ChildOutcome;
use aruna_core::effects::{Effect, NetEffect, StorageEffect};
use aruna_core::errors::BlobError;
use aruna_core::events::{Event, NetEvent};
use aruna_core::id_mint::run_entropy;
use aruna_core::operation::{SubOperation, boxed_suboperation};
use aruna_core::structs::storage::backend_import::{DEFAULT_PATTERN, object_key};
use aruna_core::structs::storage::discovery::{DiscoveryRule, DiscoveryRules};
use aruna_core::structs::storage::format::Compression;
use aruna_core::structs::storage::group_backend::GroupBackendKind;
use aruna_core::structs::storage::routing::{RoutingTarget, StorageRoutingRule};
use aruna_core::task::TaskEvent;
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
    /// The provider fails for this bucket.
    refused: Option<String>,
    /// The key may only read this older provider bucket.
    readonly: Option<String>,
    /// Another account owns the buckets with these numbers.
    foreign: Vec<u32>,
    /// When the import schedule was last told to look again.
    woken: Option<Duration>,
    /// The provider buckets asked for, in order.
    asked: Vec<String>,
    /// What another writer changes while the provider looks for a bucket.
    meanwhile: Vec<Change>,
    /// What another writer changes once the files are being counted.
    counting: Vec<Change>,
    runs: u32,
}

impl World {
    /// Bucket `genes`, linked 1:1 to provider bucket `lab`, which holds `files` files.
    async fn new(files: usize) -> Self {
        let mut world = Self {
            storage: MemoryStorage::open(),
            provider: BTreeMap::new(),
            refused: None,
            readonly: None,
            foreign: Vec::new(),
            woken: None,
            asked: Vec::new(),
            meanwhile: Vec::new(),
            counting: Vec::new(),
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
                if matches!(&effect, Effect::Storage(StorageEffect::Iter { key_space, .. })
                    if *key_space == IMPORTED_OBJECT_KEYSPACE)
                {
                    for (key_space, key, value) in std::mem::take(&mut self.counting) {
                        self.change(key_space, key, value).await;
                    }
                }
                let event = match effect {
                    Effect::Storage(effect) => self.storage.send_storage_effect(effect).await,
                    Effect::Blob(effect) => Event::blob(self.answer(*effect).await),
                    Effect::SubOperation(child) => self.finish(child).await,
                    Effect::Delay(_) => Event::Delayed,
                    // Without a realm no other server is asked.
                    Effect::Net(NetEffect::LocalNode) => Event::Net(NetEvent::LocalNode(None)),
                    Effect::Task(TaskEffect::ShortenTimer { key, after }) => {
                        assert_eq!(key, TaskKey::RunBackendImports);
                        self.woken = Some(after);
                        Event::Task(TaskEvent::TimerScheduled { key, after })
                    }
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
            BlobEffect::EnsureBucket {
                bucket,
                unused: true,
                ..
            } => {
                self.asked.push(bucket.clone());
                for (key_space, key, value) in std::mem::take(&mut self.meanwhile) {
                    self.change(key_space, key, value).await;
                }
                if self.refused.as_ref() == Some(&bucket) {
                    let text = "No access to the bucket.".to_string();
                    return BlobEvent::Error(BlobError::WriteError(text));
                }
                let number = bucket.rsplit('-').next().and_then(|end| end.parse().ok());
                if number.is_some_and(|number| self.foreign.contains(&number)) {
                    let text = format!("No access to bucket `{bucket}`.");
                    return BlobEvent::Error(BlobError::MakeBucketError(text));
                }
                let created = !self.provider.contains_key(&bucket);
                self.provider.entry(bucket.clone()).or_default();
                let used = self.provider.get(&bucket) != Some(&0);
                BlobEvent::BucketReady { created, used }
            }
            BlobEffect::HeadBucket { bucket, .. } => BlobEvent::BucketExists {
                exists: self.provider.contains_key(&bucket),
                writable: Some(self.readonly.as_ref() != Some(&bucket)),
            },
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
        self.run(read.counting(true)).await.unwrap()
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
        .map(|found| (found.bucket.as_str(), found.objects.unwrap(), found.open))
        .collect()
}

#[tokio::test]
async fn full_bucket_opens() {
    // A bucket that is over the limit already gets its next provider bucket with the setting.
    let mut world = World::new(3).await;
    let mapping = DiscoveryRules {
        rules: vec![DiscoveryRule {
            pattern: "*.fna".to_string(),
            folder: "seq/".to_string(),
        }],
    };
    let mapping: Value = mapping.to_bytes().unwrap().into();
    let first = link(FIRST, BUCKET, "lab").key();
    let row = (IMPORT_DISCOVERY_KEYSPACE, first, mapping.clone());
    world.write(vec![row]).await;

    world.set(files(2)).await.unwrap();

    let status = world.status(BUCKET).await;
    assert_eq!(shown(&status), [("lab", 3, false), ("lab-2", 0, true)]);
    assert_eq!((status.limits, status.failure), (files(2), None));
    assert_eq!(status.buckets[0].bytes, Some(30));
    // The schedule looks again even when the request ends before the opening does.
    let again = Duration::from_millis(OPEN_RETRY_MS);
    assert_eq!(world.woken, Some(again));
    // The new link stands for the full one: the same bucket, schedule and mapping rules.
    let rules = world.rules().await;
    let [old, new] = rules.as_slice() else {
        panic!("expected two links, got {rules:?}");
    };
    assert_eq!((old.import_id, new.mapped_bucket()), (FIRST, Some("lab-2")));
    assert_eq!((&new.bucket, &new.schedule), (&old.bucket, &old.schedule));
    let copied = world.stored(IMPORT_DISCOVERY_KEYSPACE, new.key()).await;
    assert_eq!(copied, Some(mapping));
    let state = world.storage_state("lab-2").await;
    assert_eq!(state.as_deref(), Some("created"));
}

#[tokio::test]
async fn half_full_waits() {
    let mut world = World::new(2).await;
    world.set(files(4)).await.unwrap();
    assert_eq!(shown(&world.status(BUCKET).await), [("lab", 2, true)]);
    assert!(world.asked.is_empty());
    // Other limits need no new count: 20 bytes fill the bucket now.
    let bytes = BucketLimits {
        max_objects: None,
        max_bytes: Some(20),
    };
    world.set(Some(bytes)).await.unwrap();
    let status = world.status(BUCKET).await;
    assert_eq!(shown(&status), [("lab", 2, false), ("lab-2", 0, true)]);
}

#[tokio::test]
async fn skips_taken_names() {
    // `lab-2` belongs to another bucket, `lab-3` holds foreign files, `lab-4` Aruna's own files
    // and `lab-5` is still being removed.
    let mut world = World::new(2).await;
    world.add_bucket(OTHER, ("seq", "lab-2"), 0).await;
    world.provider.insert("lab-3".to_string(), 1);
    let record = storage(&[("layout:lab-4", "true"), ("bucket:lab-5", "deleting")]);
    world.write(record_writes(&record).unwrap()).await;
    world.set(files(2)).await.unwrap();
    let status = world.status(BUCKET).await;
    assert_eq!(shown(&status), [("lab", 2, false), ("lab-6", 0, true)]);
    assert_eq!(world.asked, ["lab-3", "lab-6"]);
}

#[tokio::test]
async fn skips_refused_names() {
    // Another account owns `lab-2` and `lab-3`.
    let mut world = World::new(2).await;
    world.foreign = vec![2, 3];
    world.set(files(2)).await.unwrap();
    let status = world.status(BUCKET).await;
    assert_eq!(shown(&status), [("lab", 2, false), ("lab-4", 0, true)]);
    assert_eq!(status.failure, None);

    // A key that may use no name at all ends after a few, with the first reason.
    let mut world = World::new(2).await;
    world.foreign = (2..100).collect();
    world.set(files(2)).await.unwrap();
    assert_eq!(world.asked.len(), NAME_TRIES);
    let failure = world.status(BUCKET).await.failure.unwrap();
    assert_eq!(failure.reason, "No access to bucket `lab-2`.");
}

#[tokio::test]
async fn takes_empty_leftover() {
    // A crash after the provider bucket was created left it empty and without a link.
    let mut world = World::new(2).await;
    world.provider.insert("lab-2".to_string(), 0);
    world.set(files(2)).await.unwrap();
    let status = world.status(BUCKET).await;
    assert_eq!(shown(&status), [("lab", 2, false), ("lab-2", 0, true)]);
    // Aruna cannot tell that it created the bucket, so it never deletes it.
    let state = world.storage_state("lab-2").await;
    assert_eq!(state.as_deref(), Some("found"));
}

#[tokio::test]
async fn lost_race_ends() {
    let (limited, key) = (BUCKET_OVERFLOW_KEYSPACE, overflow_key(GROUP, BUCKET));
    let value = |limits, open| Some(limits_row(BUCKET, limits, open).2);
    let first = link(FIRST, BUCKET, "lab").key();
    let changes = [
        // Another run opened a bucket, the limits were cleared or raised, the bucket is gone.
        (limited, key.clone(), value(files(2), OTHER)),
        (limited, key.clone(), value(None, FIRST)),
        (limited, key.clone(), value(files(100), FIRST)),
        (limited, key, None),
        // The full link is gone.
        (BACKEND_IMPORT_KEYSPACE, first, None),
    ];
    for (space, key, value) in changes {
        let mut world = World::new(2).await;
        let rows = vec![limits_row(BUCKET, files(2), FIRST), counts_row(FIRST, 2)];
        world.write(rows).await;
        world.meanwhile = vec![(space, key.clone(), value.clone())];
        assert!(!world.open_next().await, "{space}: {value:?}");
        assert_eq!(world.asked, ["lab-2"]);
        // Nothing is linked, and what the other writer stored stays as it is.
        assert_eq!(world.stored(space, key).await, value);
        let others = world.rules().await;
        assert!(others.iter().all(|rule| rule.import_id == FIRST));
        let overflow = world.overflow().await;
        assert!(overflow.is_none_or(|row| row.failure.is_none()));
    }
}

#[tokio::test]
async fn failure_waits_minute() {
    let mut world = World::new(2).await;
    world.refused = Some("lab-2".to_string());
    // The refusal is stored with the limits and does not fail them.
    world.set(files(2)).await.unwrap();
    let failure = OpenFailure {
        reason: "No access to the bucket.".to_string(),
        at_ms: NOW_MS,
    };
    let status = world.status(BUCKET).await;
    assert_eq!((status.limits, &status.failure), (files(2), &Some(failure)));
    assert_eq!(shown(&status), [("lab", 2, true)]);

    world.refused = None;
    let retry_at = NOW_MS + OPEN_RETRY_MS;
    let early = OpenFullOperation::new(retry_at - 1);
    assert_eq!(world.run(early).await, Ok(true));
    assert_eq!(world.asked, ["lab-2"]);
    assert_eq!(world.run(OpenFullOperation::new(retry_at)).await, Ok(true));
    let status = world.status(BUCKET).await;
    assert_eq!(shown(&status), [("lab", 2, false), ("lab-2", 0, true)]);
    assert_eq!(status.failure, None);
}

#[tokio::test]
async fn missing_storage_fails() {
    // A storage disabled later is named as the reason, before the provider is asked.
    let mut world = World::new(2).await;
    world.write(vec![limits_row(BUCKET, files(2), FIRST)]).await;
    let mut record = storage(&[]);
    record.disabled = true;
    world.write(record_writes(&record).unwrap()).await;
    assert!(!world.open_next().await);
    let failure = world.overflow().await.unwrap().failure.unwrap();
    assert_eq!(failure.reason, NO_STORAGE);
    assert!(world.asked.is_empty());
}

#[tokio::test]
async fn room_ends_failure() {
    // Deletes left room before the next try, so nothing opens. The files are not counted again.
    let mut world = World::new(1).await;
    let row = BucketOverflow {
        limits: files(5),
        open: FIRST,
        failure: Some(OpenFailure {
            reason: "No access to the bucket.".to_string(),
            at_ms: 1,
        }),
    };
    let row = overflow_write(GROUP, BUCKET, &row).unwrap();
    world.write(vec![row, counts_row(FIRST, 4)]).await;
    assert_eq!(world.run(OpenFullOperation::new(NOW_MS)).await, Ok(true));
    assert!(world.asked.is_empty());
    assert_eq!(world.count(FIRST).await, Some(4));
    assert_eq!(world.overflow().await.unwrap().failure, None);
}

#[tokio::test]
async fn refills_older_bucket() {
    let mut world = World::new(20).await;
    world.set(files(20)).await.unwrap();
    let second = world.status(BUCKET).await.buckets[1].import_id;
    let full = async |world: &mut World, counts: [Row; 2]| {
        world.write(counts.to_vec()).await;
        assert_eq!(world.run(OpenFullOperation::new(NOW_MS)).await, Ok(true));
    };

    // Two deleted files are a tenth of the limit, so `lab` takes new files again.
    full(&mut world, [counts_row(FIRST, 18), counts_row(second, 20)]).await;
    let status = world.status(BUCKET).await;
    assert_eq!(shown(&status), [("lab", 18, true), ("lab-2", 20, false)]);
    assert_eq!(world.asked, ["lab-2"]);

    // One free place is too little to go back to `lab-2`, so a new provider bucket opens.
    full(&mut world, [counts_row(FIRST, 20), counts_row(second, 19)]).await;
    let status = world.status(BUCKET).await;
    let expected = [("lab", 20, false), ("lab-2", 19, false), ("lab-3", 0, true)];
    assert_eq!(shown(&status), expected);
    assert_eq!(world.asked, ["lab-2", "lab-3"]);

    // `lab` has room again, but the key may not write there any more, so `lab-2` is next.
    let third = status.buckets[2].import_id;
    world.write(vec![counts_row(third, 20)]).await;
    world.readonly = Some("lab".to_string());
    full(&mut world, [counts_row(FIRST, 0), counts_row(second, 0)]).await;
    let expected = [("lab", 0, false), ("lab-2", 0, true), ("lab-3", 20, false)];
    assert_eq!(shown(&world.status(BUCKET).await), expected);
    assert_eq!(world.asked, ["lab-2", "lab-3"]);

    // A run that saw an earlier open provider bucket changes nothing.
    let late = SettleOpening {
        group_id: GROUP,
        bucket: BUCKET.to_string(),
        open: third,
        next: FIRST,
        failure: None,
        written: false,
    };
    world.run(late).await.unwrap();
    assert_eq!(shown(&world.status(BUCKET).await), expected);
}

#[tokio::test]
async fn recount_keeps_additions() {
    // The count is five files too high, and an upload counts two more during the recount.
    let mut world = World::new(4).await;
    let rule = link(FIRST, BUCKET, "lab");
    let recount = async |world: &mut World| {
        let recounted = world.run(RecountOperation::new(&rule)).await.unwrap();
        recounted.map(|counts| counts.objects)
    };
    let rows = vec![limits_row(BUCKET, files(9), FIRST), counts_row(FIRST, 9)];
    world.write(rows).await;
    let (space, key, value) = counts_row(FIRST, 11);
    world.counting = vec![(space, key, Some(value))];
    assert_eq!(recount(&mut world).await, Some(4));
    assert_eq!(world.count(FIRST).await, Some(6));

    // Another recount ended first: it kept two uploads, or it missed files that are here now.
    for (ended, kept) in [(6, 6), (1, 4)] {
        let (space, key, _) = counts_row(FIRST, 0);
        let row = BucketCounters {
            objects: ended,
            versions: 1,
            ..Default::default()
        };
        world.write(vec![counts_row(FIRST, 9)]).await;
        let row = row.to_bytes().unwrap().into();
        world.counting = vec![(space, key, Some(row))];
        assert_eq!(recount(&mut world).await, Some(4));
        assert_eq!(world.count(FIRST).await, Some(kept));
    }

    // Without another change the count is exact, and a bucket without limits keeps none.
    assert_eq!(recount(&mut world).await, Some(4));
    assert_eq!(world.count(FIRST).await, Some(4));

    // An upload that ends while the files are read counts once, wherever its name sorts.
    let upload = [counts_row(FIRST, 5), file_row(FIRST, "lab/9")];
    world.counting = upload
        .map(|(space, key, value)| (space, key, Some(value)))
        .into();
    assert_eq!(recount(&mut world).await, Some(4));
    assert_eq!(world.count(FIRST).await, Some(5));
    world.set(None).await.unwrap();
    let counted = recount(&mut world).await;
    assert_eq!((counted, world.count(FIRST).await), (None, None));
}

#[tokio::test]
async fn clearing_keeps_open() {
    // With one provider bucket the row and the count go.
    let mut world = World::new(2).await;
    world.set(files(9)).await.unwrap();
    assert_eq!(world.count(FIRST).await, Some(2));
    world.set(None).await.unwrap();
    assert_eq!(world.overflow().await, None);
    assert_eq!(world.count(FIRST).await, None);

    // With several the row stays, as it names the one that takes new files.
    world.set(files(2)).await.unwrap();
    world.set(None).await.unwrap();
    let status = world.status(BUCKET).await;
    assert_eq!(shown(&status), [("lab", 2, false), ("lab-2", 0, true)]);
    assert_eq!(status.limits, None);
    assert_eq!(world.run(OpenFullOperation::new(NOW_MS)).await, Ok(false));

    // Without limits a deleted file also leaves the shown files of the older provider bucket.
    let (space, key, _) = file_row(FIRST, "lab/0");
    world.change(space, key, None).await;
    let status = world.status(BUCKET).await;
    assert_eq!(shown(&status), [("lab", 1, false), ("lab-2", 0, true)]);

    // New limits count the open provider bucket only and go on from there.
    let open = status.buckets[1].import_id;
    world.write(vec![file_row(open, "lab-2/a")]).await;
    world.set(files(1)).await.unwrap();
    let status = world.status(BUCKET).await;
    let expected = [("lab", 2, false), ("lab-2", 1, false), ("lab-3", 0, true)];
    assert_eq!(shown(&status), expected);
}

#[tokio::test]
async fn refuses_unfit_buckets() {
    let mut tagged = link(FIRST, BUCKET, "lab");
    tagged.write_pattern = DEFAULT_PATTERN.to_string();
    let fixed = record_writes(&storage(&[("bucket", "fixed")])).unwrap();
    let mut disabled = storage(&[]);
    disabled.disabled = true;
    let disabled = record_writes(&disabled).unwrap();
    let none = BucketLimits::default();
    for (rows, limits, reason) in [
        (vec![rule_row(&tagged)], files(1), UNLINKED.to_string()),
        (fixed, files(1), FIXED_BUCKET.to_string()),
        (disabled, files(1), NO_STORAGE.to_string()),
        (Vec::new(), Some(none), LimitError::Missing.to_string()),
        (Vec::new(), files(0), LimitError::Zero.to_string()),
    ] {
        let mut world = World::new(2).await;
        if !rows.is_empty() {
            world.write(rows).await;
        }
        let refused = Err(ImportRuleError::Invalid(reason));
        assert_eq!(world.set(limits).await, refused);
        assert_eq!(world.overflow().await, None);
        assert!(world.asked.is_empty());
    }
}

#[tokio::test]
async fn stale_count_refused() {
    // A count belongs to one provider bucket and ends with its limits.
    for (row, counted) in [
        (limits_row(BUCKET, files(5), OTHER), true),
        (limits_row(BUCKET, None, FIRST), false),
    ] {
        let mut world = World::new(2).await;
        world.write(vec![row.clone()]).await;
        let store = StoreLimits {
            link: link(FIRST, BUCKET, "lab"),
            limits: files(9).unwrap(),
            counts: counted.then(BucketCounters::default),
            written: false,
        };
        let changed = Err(ImportRuleError::Conflict(LINKS_CHANGED.to_string()));
        assert_eq!(world.run(store).await, changed);
        assert_eq!(world.stored(row.0, row.1).await, Some(row.2));
    }
}

#[tokio::test]
async fn failures_stop_nobody() {
    // Two full buckets lie more than a page apart; the first one fails.
    let mut world = World::new(0).await;
    let (first, last) = (Ulid::from_parts(5, 1), Ulid::from_parts(5, 2));
    world.add_bucket(first, ("a", "one"), 2).await;
    world.add_bucket(last, ("z", "two"), 2).await;
    world.refused = Some("one-2".to_string());
    let mut rows = vec![counts_row(first, 2), counts_row(last, 2)];
    rows.push(limits_row("a", files(2), first));
    rows.push(limits_row("z", files(2), last));
    rows.extend((0..LIMIT_PAGE).map(|at| limits_row(&format!("m{at:04}"), files(2), OTHER)));
    world.write(rows).await;

    assert_eq!(world.run(OpenFullOperation::new(NOW_MS)).await, Ok(true));

    assert_eq!(world.asked, ["one-2", "two-2"]);
    assert!(world.status("a").await.failure.is_some());
    let status = world.status("z").await;
    assert_eq!(shown(&status), [("two", 2, false), ("two-2", 0, true)]);
}

#[tokio::test]
async fn counts_unlimited_files() {
    // Without limits nothing keeps a count, so a read counts the files.
    let mut world = World::new(2).await;
    let status = world.status(BUCKET).await;
    assert_eq!(shown(&status), [("lab", 2, true)]);
    assert_eq!((status.limits, status.buckets[0].bytes), (None, Some(20)));
    assert_eq!((status.blocked, world.count(FIRST).await), (None, None));
    // A plain read counts nothing, so opening a page never reads the record of each file.
    let read = ReadOverflowOperation::new(GROUP, BUCKET.to_string());
    let found = world.run(read).await.unwrap().buckets.remove(0);
    assert_eq!((found.objects, found.bytes, found.open), (None, None, true));
}

#[tokio::test]
async fn names_blocking_reason() {
    // A bucket without a 1:1 link, on a disabled storage or in a fixed bucket takes no limits.
    let mut world = World::new(1).await;
    let status = world.status("other").await;
    assert_eq!(status.blocked.as_deref(), Some(UNLINKED));
    assert!(status.buckets.is_empty());
    let mut disabled = storage(&[]);
    disabled.disabled = true;
    for (record, reason) in [
        (disabled, NO_STORAGE),
        (storage(&[("bucket", "fixed")]), FIXED_BUCKET),
    ] {
        world.write(record_writes(&record).unwrap()).await;
        assert_eq!(world.status(BUCKET).await.blocked.as_deref(), Some(reason));
        let refused = world.set(files(5)).await;
        assert_eq!(refused, Err(ImportRuleError::Invalid(reason.to_string())));
    }
}
