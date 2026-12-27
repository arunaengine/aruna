//! Tests mapped bucket creation: provider bucket links, templates, mirrors and table registration.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::*;
use aruna_core::calls::ChildOutcome;
use aruna_core::effects::{Effect, StorageEffect};
use aruna_core::errors::BlobError;
use aruna_core::events::{BlobEvent, Event, StorageEvent};
use aruna_core::keyspaces::BACKEND_IMPORT_KEYSPACE;
use aruna_core::structs::storage::backend_import::BackendImport;
use aruna_core::structs::storage::cleanup::CleanupStrategy;
use aruna_core::structs::storage::format::Compression;
use aruna_core::structs::storage::group_backend::GroupBackendKind;
use aruna_core::task::{TaskEvent, TaskKey};
use aruna_core::types::{Effects, TxnId};
use aruna_core::user::id::UserId;
use std::collections::HashMap;
use std::time::SystemTime;
use ulid::Ulid;

type Stepper = crate::stepper::Stepper<BucketInfo, CreateBucketError>;

const GROUP: Ulid = Ulid::from_parts(1, 1);
const BACKEND: Ulid = Ulid::from_parts(2, 2);

fn info() -> BucketInfo {
    BucketInfo {
        group_id: GROUP,
        created_at: SystemTime::UNIX_EPOCH,
        created_by: UserId::default(),
        cors_configuration: None,
        storage_routing: Vec::new(),
        placement_policies: Vec::new(),
        placement_policy_generation: 0,
        compression: Compression::Off,
        distribution: None,
    }
}

/// A storage without a bucket, whose template names the provider bucket.
fn storage() -> Value {
    storage_with(("bucket_template", "team-a-{bucket}"))
}

fn storage_with(naming: (&str, &str)) -> Value {
    storage_on(&[("endpoint", "https://s3.example.test"), naming])
}

fn storage_on(public: &[(&str, &str)]) -> Value {
    let record = GroupStorage {
        backend_id: BACKEND,
        group_id: GROUP,
        name: "tenant".to_string(),
        kind: GroupBackendKind::S3,
        public_config: public
            .iter()
            .map(|(key, value)| (key.to_string(), value.to_string()))
            .collect::<HashMap<_, _>>(),
        created_at: SystemTime::UNIX_EPOCH,
        updated_at: SystemTime::UNIX_EPOCH,
        created_by: UserId::default(),
        disabled: false,
        cleanup: CleanupStrategy::Retain,
    };
    record.to_bytes().unwrap().into()
}

fn routing() -> Value {
    let routing = GroupStorageRouting {
        group_id: GROUP,
        default_target: Some(RoutingTarget::Backend(BackendRef::Group(BACKEND))),
        updated_at: SystemTime::UNIX_EPOCH,
        updated_by: UserId::default(),
    };
    routing.to_bytes().unwrap().into()
}

fn batch(values: Vec<Option<Value>>) -> Event {
    let values = values
        .into_iter()
        .map(|v| (Key::from(Vec::new()), v))
        .collect();
    Event::Storage(StorageEvent::BatchReadResult { values })
}

fn written() -> Event {
    Event::Storage(StorageEvent::BatchWriteResult {
        entries: Vec::new(),
    })
}

fn group() -> Value {
    let group = Group {
        display_name: "Spire".to_string(),
        group_id: GROUP,
        realm_id: aruna_core::structs::identity::realm::RealmId([1u8; 32]),
        roles: Default::default(),
        owner: UserId::default(),
    };
    postcard::to_allocvec(&group).unwrap().into()
}

fn no_rules() -> Event {
    Event::Storage(StorageEvent::IterResult {
        values: Vec::new(),
        next_start_after: None,
    })
}

/// Fails when `effects` open a transaction or run a storage call in one.
fn assert_outside(effects: &Effects) {
    let inside = |effect: &Effect| {
        matches!(
            effect,
            Effect::Storage(
                StorageEffect::StartTransaction { .. }
                    | StorageEffect::Read {
                        txn_id: Some(_),
                        ..
                    }
                    | StorageEffect::BatchRead {
                        txn_id: Some(_),
                        ..
                    }
                    | StorageEffect::Iter {
                        txn_id: Some(_),
                        ..
                    }
            )
        )
    };
    assert!(!effects.iter().any(inside), "{effects:?}");
}

/// Runs a mapped create up to the ensure of the provider bucket, all outside a transaction.
fn until_ensure() -> (Stepper, Effects) {
    until_ensure_on(storage())
}

fn until_ensure_on(storage: Value) -> (Stepper, Effects) {
    let (mut operation, mut effects) =
        Stepper::new(CreateBucketOperation::new("x".to_string(), info()).mapped());
    assert_outside(&effects);
    for event in [
        batch(vec![None, None]),
        batch(vec![Some(routing())]),
        batch(vec![Some(storage), Some(group())]),
        no_rules(),
    ] {
        effects = operation.step(event);
        assert_outside(&effects);
    }
    // The connection is asked about in a child, which finds the provider bucket free here.
    assert!(matches!(effects.as_slice(), [Effect::SubOperation(_)]));
    let free = ChildOutcome::new(Ok::<_, IoError>(false));
    let effects = operation.step(Event::Child(free));
    (operation, effects)
}

/// Answers the checks the transaction runs again after the ensure.
fn rechecked(operation: &mut Stepper, txn_id: TxnId, storage: Value) -> Effects {
    let effects = operation.step(Event::blob(BlobEvent::BucketReady {
        created: true,
        used: false,
    }));
    assert_eq!(
        effects.as_slice(),
        [Effect::Storage(StorageEffect::StartTransaction {
            read: false
        })]
    );
    operation.step(Event::Storage(StorageEvent::TransactionStarted { txn_id }));
    operation.step(batch(vec![None, None]));
    operation.step(batch(vec![Some(routing())]));
    operation.step(batch(vec![Some(storage), Some(group())]))
}

#[test]
fn links_provider_bucket() {
    let txn_id = TxnId::default();
    let (mut operation, effects) = until_ensure();
    assert_eq!(
        effects.as_slice(),
        [Effect::blob(BlobEffect::EnsureBucket {
            backend: BackendRef::Group(BACKEND),
            bucket: "team-a-x".to_string(),
            unused: false,
        })]
    );
    rechecked(&mut operation, txn_id, storage());
    operation.step(no_rules());
    operation.step(written());
    operation.step(written());
    operation.step(written());
    let bucket: Value = info().to_bytes().unwrap().into();
    let reads = vec![Some(bucket), None, Some(storage()), None, Some(storage())];
    // The link skips the ensured bucket and goes on to its transaction reads.
    let effects = operation.step(batch(reads.clone()));
    assert!(matches!(
        effects.as_slice(),
        [Effect::Storage(StorageEffect::BatchRead {
            txn_id: Some(_),
            ..
        })]
    ));
    operation.step(batch(reads));
    let effects = operation.step(no_rules());
    let [
        Effect::Storage(StorageEffect::BatchWrite {
            writes,
            txn_id: Some(_),
        }),
    ] = effects.as_slice()
    else {
        panic!("expected the link writes, got {effects:?}");
    };
    let rule = writes
        .iter()
        .find(|(space, ..)| *space == BACKEND_IMPORT_KEYSPACE)
        .map(|(_, _, value)| BackendImport::from_bytes(value).unwrap())
        .unwrap();
    assert_eq!(rule.mapped_bucket(), Some("team-a-x"));
    assert_eq!((rule.bucket.as_str(), rule.schedule), ("x", None));
    let record = writes
        .iter()
        .find(|(space, ..)| *space == STORAGE_BACKEND_KEYSPACE)
        .map(|(_, _, value)| GroupStorage::from_bytes(value).unwrap())
        .unwrap();
    assert_eq!(
        record
            .public_config
            .get("bucket:team-a-x")
            .map(String::as_str),
        Some("created")
    );
    // The link writes join the bucket's own transaction, which commits last.
    let effects = operation.step(written());
    assert_eq!(
        effects.as_slice(),
        [Effect::Storage(StorageEffect::CommitTransaction { txn_id })]
    );
    let effects = operation.step(Event::Storage(StorageEvent::TransactionCommitted {
        txn_id,
        sequence: 1,
    }));
    assert_eq!(effects.as_slice(), [schedule_snapshot_publish()]);
    operation.step(Event::Task(TaskEvent::TimerScheduled {
        key: TaskKey::PublishUsageSnapshots,
        after: std::time::Duration::ZERO,
    }));
    assert_eq!(operation.finish(), Ok(info()));
}

#[test]
fn stores_group_limits() {
    // The limits of the group default commit with the bucket and name its link as open.
    let txn_id = TxnId::default();
    let limited = storage_on(&[
        ("endpoint", "https://s3.example.test"),
        ("bucket_template", "team-a-{bucket}"),
        ("bucket_max_objects", "10"),
    ]);
    let (mut operation, _) = until_ensure_on(limited.clone());
    rechecked(&mut operation, txn_id, limited.clone());
    operation.step(no_rules());
    operation.step(written());
    operation.step(written());
    operation.step(written());
    let bucket: Value = info().to_bytes().unwrap().into();
    let storage = Some(limited);
    let reads = vec![Some(bucket), None, storage.clone(), None, storage];
    operation.step(batch(reads.clone()));
    operation.step(batch(reads));
    let effects = operation.step(no_rules());
    let [Effect::Storage(StorageEffect::BatchWrite { writes, .. })] = effects.as_slice() else {
        panic!("expected the link writes, got {effects:?}");
    };
    let link = BackendImport::from_bytes(&writes[0].2).unwrap();
    let effects = operation.step(written());
    let [
        Effect::Storage(StorageEffect::BatchWrite {
            writes,
            txn_id: Some(_),
        }),
    ] = effects.as_slice()
    else {
        panic!("expected the limits, got {effects:?}");
    };
    let [(space, key, value)] = writes.as_slice() else {
        panic!("expected one row, got {writes:?}");
    };
    assert_eq!(*space, BUCKET_OVERFLOW_KEYSPACE);
    assert_eq!(*key, overflow_key(GROUP, "x"));
    let row = BucketOverflow::from_bytes(value).unwrap();
    assert_eq!((row.open, row.failure), (link.import_id, None));
    assert_eq!(row.limits.and_then(|limits| limits.max_objects), Some(10));
    let effects = operation.step(written());
    assert_eq!(
        effects.as_slice(),
        [Effect::Storage(StorageEffect::CommitTransaction { txn_id })]
    );
    // The schedule looks at the new limits once they are committed.
    let effects = operation.step(Event::Storage(StorageEvent::TransactionCommitted {
        txn_id,
        sequence: 1,
    }));
    let wake = Effect::Task(TaskEffect::ShortenTimer {
        key: TaskKey::RunBackendImports,
        after: std::time::Duration::ZERO,
    });
    assert_eq!(effects.as_slice(), [wake]);
}

#[test]
fn fills_bucket_template() {
    let storage = storage_with(("bucket_template", "aruna-{group}-{bucket}"));
    let (_, effects) = until_ensure_on(storage);
    assert_eq!(
        effects.as_slice(),
        [Effect::blob(BlobEffect::EnsureBucket {
            backend: BackendRef::Group(BACKEND),
            bucket: "aruna-spire-x".to_string(),
            unused: false,
        })]
    );
}

#[test]
fn refuses_bad_providers() {
    // A group name that breaks the bucket name is refused, not split into a folder.
    let template = storage_with(("bucket_template", "aruna-{group}-{bucket}"));
    let mut odd = Group::from_bytes(&group()).unwrap();
    odd.display_name = "lab/sub".to_string();
    let (mut operation, _) =
        Stepper::new(CreateBucketOperation::new("x".to_string(), info()).mapped());
    operation.step(batch(vec![None, None]));
    operation.step(batch(vec![Some(routing())]));
    let odd = postcard::to_allocvec(&odd).unwrap().into();
    operation.step(batch(vec![Some(template.clone()), Some(odd)]));
    assert!(matches!(
        operation.finish(),
        Err(CreateBucketError::ProviderBucket(ImportRuleError::Invalid(
            _
        )))
    ));

    // One that is being removed is refused before a check that would make it again.
    let leaving = storage_on(&[
        ("endpoint", "https://s3.example.test"),
        ("bucket_template", "team-a-{bucket}"),
        ("bucket:team-a-x", "deleting"),
    ]);
    let (mut operation, _) =
        Stepper::new(CreateBucketOperation::new("x".to_string(), info()).mapped());
    operation.step(batch(vec![None, None]));
    operation.step(batch(vec![Some(routing())]));
    operation.step(batch(vec![Some(leaving), Some(group())]));
    assert!(matches!(
        operation.finish(),
        Err(CreateBucketError::ProviderBucket(
            ImportRuleError::Conflict(_)
        ))
    ));

    // A provider bucket another rule uses is never linked again.
    let (mut operation, _) =
        Stepper::new(CreateBucketOperation::new("x".to_string(), info()).mapped());
    operation.step(batch(vec![None, None]));
    operation.step(batch(vec![Some(routing())]));
    operation.step(batch(vec![Some(template), Some(group())]));
    let rule = BackendImport {
        import_id: Ulid::from_parts(5, 5),
        group_id: GROUP,
        backend_id: BACKEND,
        backend_prefix: "aruna-spire-x/".to_string(),
        bucket: "other".to_string(),
        key_prefix: String::new(),
        schedule: None,
        created_by: UserId::default(),
        created_at: SystemTime::UNIX_EPOCH,
        updated_at: SystemTime::UNIX_EPOCH,
        last_job: None,
        last_started_ms: None,
        write_backend_id: None,
        write_prefix: None,
        write_pattern: PLAIN_PATTERN.to_string(),
    };
    operation.step(Event::Storage(StorageEvent::IterResult {
        values: vec![(rule.key(), rule.to_bytes().unwrap().into())],
        next_start_after: None,
    }));
    assert!(matches!(
        operation.finish(),
        Err(CreateBucketError::ProviderBucket(
            ImportRuleError::Conflict(_)
        ))
    ));
}

#[test]
fn rechecks_in_transaction() {
    // A template changed after the ensure names another bucket, which the create refuses.
    let txn_id = TxnId::default();
    let (mut operation, _) = until_ensure();
    let other = storage_with(("bucket_template", "aruna-{group}-{bucket}"));
    let effects = rechecked(&mut operation, txn_id, other);
    assert_eq!(
        effects.as_slice(),
        [Effect::Storage(StorageEffect::AbortTransaction { txn_id })]
    );
    assert!(matches!(
        operation.finish(),
        Err(CreateBucketError::ProviderBucket(
            ImportRuleError::Conflict(_)
        ))
    ));
}

#[test]
fn ensure_failure_aborts() {
    // The ensure runs before the transaction, so a refusal has nothing to abort.
    let (mut operation, _) = until_ensure();
    let refused = BlobError::WriteError("No access to bucket `team-a-x`.".to_string());
    let effects = operation.step(Event::blob(BlobEvent::Error(refused)));
    assert!(effects.is_empty(), "{effects:?}");
    assert!(operation.is_complete());
    assert!(matches!(
        operation.finish(),
        Err(CreateBucketError::ProviderBucket(ImportRuleError::Invalid(
            _
        )))
    ));
}

#[test]
fn mirrors_skip_mapping() {
    let (mut operation, _) = Stepper::new(CreateBucketOperation::new("x".to_string(), info()));
    let txn_id = TxnId::default();
    operation.step(Event::Storage(StorageEvent::TransactionStarted { txn_id }));
    let effects = operation.step(batch(vec![None, None]));
    assert!(matches!(
        effects.as_slice(),
        [Effect::Storage(StorageEffect::BatchWrite { writes, .. })]
            if writes[0].0 == S3_BUCKET_KEYSPACE
    ));
}

#[test]
fn tables_register_together() {
    // A table bucket writes its registration, bound to the new incarnation, and its group
    // index with the bucket row.
    let create = CreateBucketOperation::new("x".to_string(), info()).as_table();
    let (mut operation, _) = Stepper::new(create);
    let txn_id = TxnId::default();
    operation.step(Event::Storage(StorageEvent::TransactionStarted { txn_id }));
    let effects = operation.step(batch(vec![None, None]));
    let [Effect::Storage(StorageEffect::BatchWrite { writes, .. })] = effects.as_slice() else {
        panic!("one write: {effects:?}")
    };
    let spaces: Vec<&str> = writes.iter().map(|write| write.0).collect();
    let expected = [
        S3_BUCKET_KEYSPACE,
        BUCKET_CREATION_KEYSPACE,
        TABLE_BUCKET_KEYSPACE,
        TABLE_GROUP_KEYSPACE,
    ];
    assert_eq!(spaces, expected);
    let creation: [u8; 16] = writes[1].2.as_ref().try_into().unwrap();
    let table = TableBucket::from_bytes(&writes[2].2).unwrap();
    assert_eq!(table.incarnation, u128::from_be_bytes(creation));
    assert_eq!(writes[3].1.as_ref(), group_key(GROUP, "x").as_slice());
}

#[test]
fn distributed_tables_refused() {
    // A table bucket is never distributed, so such a create fails before it writes.
    let mut distributed = info();
    distributed.distribution = Some(
        aruna_core::structs::storage::distribution::DistributionBinding {
            set_id: Ulid::from_bytes([5; 16]),
            member_id: Ulid::from_bytes([6; 16]),
            incarnation: 0,
            revision: Default::default(),
        },
    );
    let create = CreateBucketOperation::new("x".to_string(), distributed).as_table();
    let (mut operation, _) = Stepper::new(create);
    let txn_id = TxnId::default();
    operation.step(Event::Storage(StorageEvent::TransactionStarted { txn_id }));
    let effects = operation.step(batch(vec![None, None]));
    assert!(
        !effects
            .iter()
            .any(|effect| matches!(effect, Effect::Storage(StorageEffect::BatchWrite { .. }))),
        "{effects:?}"
    );
    assert!(matches!(
        operation.finish(),
        Err(CreateBucketError::TableDistributed)
    ));
}
