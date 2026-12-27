//! Tests import rule creation: bucket ensure order, routing rules, overlaps and folder moves.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::*;
use aruna_core::calls::{ChildOutcome, IoError};
use aruna_core::effects::StorageEffect;
use aruna_core::errors::BlobError;
use aruna_core::events::StorageEvent;
use aruna_core::structs::storage::backend_import::DEFAULT_PATTERN;
use aruna_core::structs::storage::cleanup::CleanupStrategy;
use aruna_core::structs::storage::group_backend::GroupBackendKind;
use aruna_core::types::{Effects, TxnId};
use std::collections::HashMap;

type Stepper = crate::stepper::Stepper<BackendImport, ImportRuleError>;

fn group() -> Ulid {
    Ulid::from_bytes([1u8; 16])
}

fn backend_id() -> Ulid {
    Ulid::from_bytes([2u8; 16])
}

fn input(backend_prefix: &str, key_prefix: &str) -> CreateImportInput {
    CreateImportInput {
        group_id: group(),
        created_by: UserId::default(),
        backend_id: backend_id(),
        backend_prefix: backend_prefix.to_string(),
        bucket: "bucket".to_string(),
        key_prefix: key_prefix.to_string(),
        schedule: Some("0 3 * * *".to_string()),
        write_backend_id: None,
        write_prefix: None,
        write_pattern: DEFAULT_PATTERN.to_string(),
        now: SystemTime::UNIX_EPOCH,
        move_existing: false,
        import_roots: BTreeMap::new(),
    }
}

fn bucket(routing: Vec<StorageRoutingRule>, compression: Compression) -> Option<Value> {
    let bucket = BucketInfo {
        group_id: group(),
        created_at: SystemTime::UNIX_EPOCH,
        created_by: UserId::default(),
        cors_configuration: None,
        storage_routing: routing,
        placement_policies: Vec::new(),
        placement_policy_generation: 0,
        compression,
        distribution: None,
    };
    Some(bucket.to_bytes().unwrap().into())
}

fn storage(public: &[(&str, &str)]) -> GroupStorage {
    GroupStorage {
        backend_id: backend_id(),
        group_id: group(),
        name: "tenant".to_string(),
        kind: GroupBackendKind::S3,
        public_config: public
            .iter()
            .map(|(key, value)| ((*key).to_string(), (*value).to_string()))
            .collect::<HashMap<_, _>>(),
        created_at: SystemTime::UNIX_EPOCH,
        updated_at: SystemTime::UNIX_EPOCH,
        created_by: UserId::default(),
        disabled: false,
        cleanup: CleanupStrategy::Retain,
    }
}

fn backend() -> Option<Value> {
    Some(storage(&[("bucket", "data")]).to_bytes().unwrap().into())
}

fn values(values: Vec<Option<Value>>) -> Event {
    let values = values
        .into_iter()
        .map(|value| (Key::from(Vec::new()), value))
        .collect();
    Event::Storage(StorageEvent::BatchReadResult { values })
}

/// Runs the operation up to its reads and answers them with `bucket`.
fn after_reads(input: CreateImportInput, bucket: Option<Value>) -> (Stepper, Effects) {
    let (mut operation, _) = Stepper::new(CreateImportOperation::new(input));
    let effects = operation.step(values(first_reads(backend())));
    assert!(matches!(
        effects.as_slice(),
        [Effect::Storage(StorageEffect::StartTransaction { .. })]
    ));
    operation.step(Event::Storage(StorageEvent::TransactionStarted {
        txn_id: TxnId::default(),
    }));
    let effects = operation.step(values(vec![bucket, None, backend(), None, backend()]));
    (operation, effects)
}

/// Answers the first read of a rule on a storage without a bucket.
fn on_split(input: CreateImportInput, record: &GroupStorage) -> (Stepper, Effects) {
    let (mut operation, _) = Stepper::new(CreateImportOperation::new(input));
    let record: Option<Value> = Some(record.to_bytes().unwrap().into());
    let effects = operation.step(values(first_reads(record)));
    // A rule bucket to check first reads the group's other rules; none overlap here.
    match effects.as_slice() {
        [Effect::Storage(StorageEffect::Iter { .. })] => {
            let effects = scan_page(&mut operation, &[]);
            // Its connection is asked about in a child, which finds it free here.
            assert!(matches!(effects.as_slice(), [Effect::SubOperation(_)]));
            let free = ChildOutcome::new(Ok::<_, IoError>(false));
            let effects = operation.step(Event::Child(free));
            (operation, effects)
        }
        _ => (operation, effects),
    }
}

/// The first read of a rule on `record` that finds the bucket, as `reads` orders it.
fn first_reads(record: Option<Value>) -> Vec<Option<Value>> {
    vec![bucket_row(), None, record.clone(), None, record]
}

#[test]
fn refuses_before_ensure() {
    // A missing Aruna bucket is refused before the provider bucket is created.
    let record = storage(&[("endpoint", "https://s3.lab")]);
    let (mut operation, effects) =
        Stepper::new(CreateImportOperation::new(input("lab-raw/", "imported/")));
    let [Effect::Storage(StorageEffect::BatchRead { reads, txn_id })] = effects.as_slice() else {
        panic!("expected one read, got {effects:?}");
    };
    let bucket: Key = b"bucket".to_vec().into();
    let storage_row = (STORAGE_BACKEND_KEYSPACE, backend_key(backend_id()));
    let expected = vec![
        (S3_BUCKET_KEYSPACE, bucket.clone()),
        (BUCKET_ENCRYPTION_KEYSPACE, bucket),
        storage_row.clone(),
        group_fence_key(group()),
        storage_row,
    ];
    assert_eq!((reads, txn_id), (&expected, &None));
    let record: Option<Value> = Some(record.to_bytes().unwrap().into());
    let effects = operation.step(values(vec![None, None, record.clone(), None, record]));
    assert!(effects.is_empty(), "{effects:?}");
    assert_eq!(
        failure(operation),
        ImportRuleError::Invalid(
            "the bucket does not exist in this group on this node".to_string()
        )
    );
}

#[test]
fn overlap_skips_ensure() {
    // A rule into a linked folder is refused before its new provider bucket is created.
    let record = storage(&[("endpoint", "https://s3.lab")]);
    let (mut operation, _) =
        Stepper::new(CreateImportOperation::new(input("lab-new/", "data/new/")));
    let stored: Option<Value> = Some(record.to_bytes().unwrap().into());
    let effects = operation.step(values(first_reads(stored)));
    assert!(
        matches!(
            effects.as_slice(),
            [Effect::Storage(StorageEffect::Iter { txn_id: None, .. })]
        ),
        "{effects:?}"
    );
    let mut linked = CreateImportOperation::new(input("lab-new/", "data/new/"))
        .record(Ulid::from_bytes([31; 16]));
    (linked.key_prefix, linked.backend_prefix) = ("data/".to_string(), "lab-old/".to_string());
    let effects = scan_page(&mut operation, std::slice::from_ref(&linked));
    assert!(effects.is_empty(), "{effects:?}");
    assert_eq!(
        failure(operation),
        ImportRuleError::Conflict(format!(
            "import {} already imports into this folder",
            linked.import_id
        ))
    );
}

#[test]
fn notes_rule_bucket() {
    let record = storage(&[("endpoint", "https://s3.lab")]);
    let (mut operation, effects) = on_split(input("lab-raw/2024/", "imported/"), &record);
    let Some(BlobEffect::EnsureBucket { bucket, .. }) = effects.first().and_then(Effect::as_blob)
    else {
        panic!("expected one bucket check, got {effects:?}");
    };
    assert_eq!(bucket, "lab-raw");

    let effects = operation.step(Event::blob(BlobEvent::BucketReady {
        created: false,
        used: false,
    }));
    assert!(matches!(
        effects.as_slice(),
        [Effect::Storage(StorageEffect::StartTransaction { .. })]
    ));
    operation.step(Event::Storage(StorageEvent::TransactionStarted {
        txn_id: TxnId::default(),
    }));
    let stored: Option<Value> = Some(record.to_bytes().unwrap().into());
    operation.step(values(vec![
        bucket_row(),
        None,
        stored.clone(),
        None,
        stored,
    ]));
    let effects = scan_page(&mut operation, &[]);
    let [Effect::Storage(StorageEffect::BatchWrite { writes, .. })] = effects.as_slice() else {
        panic!("expected one batch write, got {effects:?}")
    };
    // The rule, the bucket routing and both copies of the storage record.
    assert_eq!(writes.len(), 4);
    let noted = GroupStorage::from_bytes(&writes[2].2).unwrap();
    assert_eq!(
        noted
            .public_config
            .get("bucket:lab-raw")
            .map(String::as_str),
        Some("found")
    );
}

#[test]
fn deleting_bucket_refuses() {
    let record = storage(&[
        ("endpoint", "https://s3.lab"),
        ("bucket:lab-raw", "deleting"),
    ]);
    let (operation, _) = on_split(input("lab-raw/2024/", "imported/"), &record);
    assert!(matches!(failure(operation), ImportRuleError::Conflict(_)));
}

#[test]
fn keeps_created_state() {
    // A bucket Aruna created stays its own when a later link finds it again.
    let record = storage(&[
        ("endpoint", "https://s3.lab"),
        ("bucket:lab-raw", "created"),
    ]);
    let (mut operation, _) = on_split(input("lab-raw/2024/", "imported/"), &record);
    operation.step(Event::blob(BlobEvent::BucketReady {
        created: false,
        used: false,
    }));
    operation.step(Event::Storage(StorageEvent::TransactionStarted {
        txn_id: TxnId::default(),
    }));
    let stored: Option<Value> = Some(record.to_bytes().unwrap().into());
    operation.step(values(vec![
        bucket_row(),
        None,
        stored.clone(),
        None,
        stored,
    ]));
    let effects = scan_page(&mut operation, &[]);
    let [Effect::Storage(StorageEffect::BatchWrite { writes, .. })] = effects.as_slice() else {
        panic!("expected one batch write, got {effects:?}")
    };
    let noted = GroupStorage::from_bytes(&writes[2].2).unwrap();
    assert_eq!(noted.bucket_state("lab-raw"), Some("created"));
}

fn bucket_row() -> Option<Value> {
    bucket(Vec::new(), Compression::Off)
}

#[test]
fn refuses_split_folders() {
    let record = storage(&[
        ("endpoint", "https://s3.lab"),
        ("default_bucket", "lab-default"),
        ("layout:lab-old", "true"),
    ]);
    let long = format!("lab-raw/{}/", "a".repeat(1000));
    let mut rooted = record.clone();
    rooted
        .public_config
        .insert("root".to_string(), format!("/{}/", "r".repeat(900)));
    let folder = format!("lab-raw/{}/", "a".repeat(200));
    let (operation, effects) = on_split(input(&folder, "imported/"), &rooted);
    assert!(effects.is_empty(), "the root leaves no room: {effects:?}");
    assert!(matches!(failure(operation), ImportRuleError::Invalid(_)));
    for (folder, conflict) in [
        ("", false),
        ("Raw/", false),
        ("lab-default/x/", true),
        ("lab-old/", true),
        ("lab-raw/_aruna_parts/", false),
        ("lab-raw/_aruna_backend_probe/", false),
        (long.as_str(), false),
    ] {
        let (operation, effects) = on_split(input(folder, "imported/"), &record);
        assert!(effects.is_empty(), "{folder}: {effects:?}");
        let error = failure(operation);
        assert_eq!(
            matches!(error, ImportRuleError::Conflict(_)),
            conflict,
            "{folder}: {error:?}"
        );
    }
}

#[test]
fn reports_bucket_error() {
    let record = storage(&[("endpoint", "https://s3.lab")]);
    let (mut operation, _) = on_split(input("lab-raw/", "imported/"), &record);
    let denied = BlobError::WriteError("No access to bucket `lab-raw`.".to_string());
    assert!(
        operation
            .step(Event::blob(BlobEvent::Error(denied)))
            .is_empty()
    );
    assert_eq!(
        failure(operation),
        ImportRuleError::Invalid("No access to bucket `lab-raw`.".to_string())
    );
}

fn scan_page(operation: &mut Stepper, rules: &[BackendImport]) -> Effects {
    let values = rules
        .iter()
        .map(|rule| (rule.key(), rule.to_bytes().unwrap().into()))
        .collect();
    operation.step(Event::Storage(StorageEvent::IterResult {
        values,
        next_start_after: None,
    }))
}

fn failure(operation: Stepper) -> ImportRuleError {
    assert!(operation.is_complete());
    operation.finish().unwrap_err()
}

#[test]
fn writes_routing_rule() {
    let (mut operation, _) = after_reads(
        input("raw/", "imported/"),
        bucket(Vec::new(), Compression::Off),
    );
    let effects = scan_page(&mut operation, &[]);

    let [Effect::Storage(StorageEffect::BatchWrite { writes, .. })] = effects.as_slice() else {
        panic!("expected one batch write, got {effects:?}")
    };
    let [(rule_space, _, rule), (bucket_space, _, bucket)] = writes.as_slice() else {
        panic!("expected the rule and the bucket record")
    };
    assert_eq!(*rule_space, BACKEND_IMPORT_KEYSPACE);
    assert_eq!(*bucket_space, S3_BUCKET_KEYSPACE);
    let rule = BackendImport::from_bytes(rule).unwrap();
    assert_eq!(
        (rule.backend_prefix.as_str(), rule.key_prefix.as_str()),
        ("raw/", "imported/")
    );
    let routing = BucketInfo::from_bytes(bucket).unwrap().storage_routing;
    assert_eq!(
        routing,
        vec![StorageRoutingRule {
            key_prefix: "imported/".to_string(),
            exact: false,
            target: RoutingTarget::Backend(BackendRef::Group(backend_id())),
        }]
    );

    operation.step(Event::Storage(StorageEvent::BatchWriteResult {
        entries: Vec::new(),
    }));
    operation.step(Event::Storage(StorageEvent::TransactionCommitted {
        txn_id: TxnId::default(),
        sequence: 1,
    }));
    assert_eq!(operation.finish().unwrap(), rule);
}

#[test]
fn starts_folder_move() {
    let mut input = input("raw/", "imported/");
    input.move_existing = true;
    let (mut operation, _) = Stepper::new(CreateImportOperation::new(input));
    operation.step(values([first_reads(backend()), vec![None, None]].concat()));
    operation.step(Event::Storage(StorageEvent::TransactionStarted {
        txn_id: TxnId::default(),
    }));
    let reads = vec![
        bucket(Vec::new(), Compression::Off),
        None,
        backend(),
        None,
        backend(),
        None,
        None,
    ];
    operation.step(values(reads));
    let effects = scan_page(&mut operation, &[]);

    let [Effect::Storage(StorageEffect::BatchWrite { writes, .. })] = effects.as_slice() else {
        panic!("expected one batch write, got {effects:?}")
    };
    let (_, _, record) = (writes.iter())
        .find(|(space, ..)| *space == aruna_core::keyspaces::COMPRESSION_MIGRATION_KEYSPACE)
        .expect("the move record");
    let record = CompressionMigration::from_bytes(record).unwrap();
    assert!(record.moving);
    assert_eq!(record.prefix, "imported/");
    let queued = writes
        .iter()
        .any(|(space, ..)| *space == aruna_core::keyspaces::COMPRESSION_QUEUE_KEYSPACE);
    assert!(queued);
    operation.step(Event::Storage(StorageEvent::BatchWriteResult {
        entries: Vec::new(),
    }));
    let effects = operation.step(Event::Storage(StorageEvent::TransactionCommitted {
        txn_id: TxnId::default(),
        sequence: 1,
    }));
    assert!(matches!(
        effects.as_slice(),
        [Effect::Task(TaskEffect::ShortenTimer { .. })]
    ));
}

#[test]
fn running_move_refuses() {
    // An unfinished move of another folder fails the rule before anything is written.
    let mut input = input("raw/", "imported/");
    input.move_existing = true;
    let (mut operation, _) = Stepper::new(CreateImportOperation::new(input));
    operation.step(values([first_reads(backend()), vec![None, None]].concat()));
    operation.step(Event::Storage(StorageEvent::TransactionStarted {
        txn_id: TxnId::default(),
    }));
    let mut running = CompressionMigration::new(Compression::Off, 1);
    (running.moving, running.prefix) = (true, "other/".to_string());
    let reads = vec![
        bucket(Vec::new(), Compression::Off),
        None,
        backend(),
        None,
        backend(),
        None,
        Some(running.to_bytes().unwrap().into()),
    ];

    let effects = operation.step(values(reads));

    assert!(matches!(
        effects.as_slice(),
        [Effect::Storage(StorageEffect::AbortTransaction { .. })]
    ));
    assert!(matches!(failure(operation), ImportRuleError::Conflict(_)));
}

#[test]
fn keeps_matching_route() {
    let routing = vec![StorageRoutingRule {
        key_prefix: "imported/".to_string(),
        exact: false,
        target: RoutingTarget::Backend(BackendRef::Group(backend_id())),
    }];
    let (mut operation, _) = after_reads(input("", "imported/"), bucket(routing, Compression::Off));
    let effects = scan_page(&mut operation, &[]);

    let [Effect::Storage(StorageEffect::BatchWrite { writes, .. })] = effects.as_slice() else {
        panic!("expected one batch write")
    };
    assert_eq!(writes.len(), 1, "the bucket record stays as it is");
}

#[test]
fn refuses_other_route() {
    let routing = vec![StorageRoutingRule {
        key_prefix: "imported/".to_string(),
        exact: false,
        target: RoutingTarget::Class("cold".to_string()),
    }];
    let (operation, effects) =
        after_reads(input("", "imported/"), bucket(routing, Compression::Off));

    assert!(matches!(
        effects.as_slice(),
        [Effect::Storage(StorageEffect::AbortTransaction { .. })]
    ));
    assert!(matches!(failure(operation), ImportRuleError::Conflict(_)));
}

#[test]
fn refuses_overlapping_import() {
    let (mut operation, _) = after_reads(
        input("", "imported/x/"),
        bucket(Vec::new(), Compression::Off),
    );
    let mut other =
        CreateImportOperation::new(input("", "imported/x/")).record(Ulid::from_bytes([32; 16]));
    other.key_prefix = "imported/".to_string();
    scan_page(&mut operation, &[other]);

    assert!(matches!(failure(operation), ImportRuleError::Conflict(_)));
}

#[test]
fn further_link_joins() {
    // Only a further link stands next to the 1:1 links of its bucket on the same storage, and
    // only with a provider bucket that no rule uses.
    let record = storage(&[("endpoint", "https://s3.lab")]);
    let stored: Option<Value> = Some(record.to_bytes().unwrap().into());
    let link = |provider: &str| CreateImportInput {
        write_pattern: "{dir}{name}".to_string(),
        ..input(provider, "")
    };
    let first = CreateImportOperation::new(link("lab/")).record(Ulid::from_bytes([31; 16]));
    assert!(first.mapped_bucket().is_some());
    let mut tagged = first.clone();
    tagged.write_pattern = DEFAULT_PATTERN.to_string();
    let mut elsewhere = first.clone();
    elsewhere.backend_id = Ulid::from_bytes([9; 16]);
    let mut foreign = first.clone();
    (foreign.bucket, foreign.backend_prefix) = ("other".to_string(), "lab-2/".to_string());
    for (other, further, joins) in [
        (&first, true, true),
        (&first, false, false),
        (&tagged, true, false),
        (&elsewhere, true, false),
        (&foreign, true, false),
    ] {
        let create = CreateImportOperation::within(link("lab-2/"));
        let mut create = create.bucket_ready(backend_id(), "lab-2".to_string(), true);
        if further {
            create = create.further_link();
        }
        create.first().unwrap();
        create
            .next(IoResult::Values(first_reads(stored.clone())))
            .unwrap();
        create
            .next(IoResult::Values(first_reads(stored.clone())))
            .unwrap();
        let rows = vec![(other.key(), other.to_bytes().unwrap().into())];
        let turn = create.next(IoResult::Page { rows, next: None });
        match joins {
            true => assert!(matches!(turn, Ok(Next::Call(IoCall::Write(_))))),
            false => assert!(matches!(turn, Err(ImportRuleError::Conflict(_)))),
        }
    }
}

#[test]
fn refuses_unsuitable_inputs() {
    let compressed = Compression::Zstd { level: 3 };
    let (operation, _) = after_reads(input("", ""), bucket(Vec::new(), compressed));
    assert!(matches!(failure(operation), ImportRuleError::Invalid(_)));

    // Aruna's own folder is refused before any bucket or transaction is touched.
    let (operation, effects) = on_split(input("data/", ""), &storage(&[("bucket", "data")]));
    assert!(effects.is_empty(), "{effects:?}");
    assert!(matches!(failure(operation), ImportRuleError::Invalid(_)));

    let (operation, _) = after_reads(input("", ""), None);
    assert!(matches!(failure(operation), ImportRuleError::Invalid(_)));

    let mut bad = input("raw", "");
    bad.schedule = Some("hourly please".to_string());
    let (operation, effects) = Stepper::new(CreateImportOperation::new(bad));
    assert!(effects.is_empty());
    assert!(matches!(failure(operation), ImportRuleError::Invalid(_)));
}

#[test]
fn needs_writable_folder() {
    use aruna_core::structs::storage::backends::ImportRoot;
    let mut folder = storage(&[("root", "projects")]);
    folder.kind = GroupBackendKind::Fs;
    let root = |writable| ImportRoot {
        path: "/srv/share".to_string(),
        groups: vec![group()],
        writable,
    };

    // A read-only folder without another write backend is refused before any write.
    let (operation, effects) = on_split(input("raw/", ""), &folder);
    assert!(effects.is_empty(), "{effects:?}");
    assert!(matches!(failure(operation), ImportRuleError::Invalid(_)));
    let mut read_only = input("raw/", "");
    read_only.import_roots = BTreeMap::from([("projects".to_string(), root(false))]);
    let (operation, effects) = on_split(read_only, &folder);
    assert!(effects.is_empty(), "{effects:?}");
    assert!(matches!(failure(operation), ImportRuleError::Invalid(_)));

    let mut writable = input("raw/", "");
    writable.import_roots = BTreeMap::from([("projects".to_string(), root(true))]);
    let (_, effects) = on_split(writable, &folder);
    assert!(matches!(
        effects.as_slice(),
        [Effect::Storage(StorageEffect::StartTransaction { .. })]
    ));
}

#[test]
fn routes_write_backend() {
    let other = Ulid::from_bytes([9u8; 16]);
    let mut moved = input("raw/", "imported/");
    moved.write_backend_id = Some(other);
    moved.write_pattern = "{dir}{name}".to_string();
    let (mut operation, _) = after_reads(moved, bucket(Vec::new(), Compression::Off));
    let effects = scan_page(&mut operation, &[]);

    let [Effect::Storage(StorageEffect::BatchWrite { writes, .. })] = effects.as_slice() else {
        panic!("expected one batch write")
    };
    let rule = BackendImport::from_bytes(&writes[0].2).unwrap();
    assert_eq!(rule.write_backend(), other);
    assert!(rule.same_name());
    let routing = BucketInfo::from_bytes(&writes[1].2)
        .unwrap()
        .storage_routing;
    assert_eq!(
        routing[0].target,
        RoutingTarget::Backend(BackendRef::Group(other))
    );
}

#[test]
fn refuses_shared_folder() {
    // Two rules that read and write one folder share it; each records its own files.
    let (mut operation, _) = after_reads(
        input("raw/x/", "imported/"),
        bucket(Vec::new(), Compression::Off),
    );
    let mut other =
        CreateImportOperation::new(input("raw/x/", "imported/")).record(Ulid::from_bytes([33; 16]));
    other.key_prefix = "elsewhere/".to_string();
    other.backend_prefix = "raw/".to_string();
    let effects = scan_page(&mut operation, std::slice::from_ref(&other));
    assert!(matches!(
        effects.as_slice(),
        [Effect::Storage(StorageEffect::BatchWrite { .. })]
    ));

    // A rule that writes elsewhere would leave unrecorded files in the shared folder.
    other.write_prefix = Some("out/".to_string());
    let (mut operation, _) = after_reads(
        input("raw/x/", "imported/"),
        bucket(Vec::new(), Compression::Off),
    );
    scan_page(&mut operation, &[other]);
    assert!(matches!(failure(operation), ImportRuleError::Conflict(_)));

    let mut bad = input("raw/", "imported/");
    bad.write_pattern = "{dir}{id}".to_string();
    let (operation, effects) = Stepper::new(CreateImportOperation::new(bad));
    assert!(effects.is_empty());
    assert!(matches!(failure(operation), ImportRuleError::Invalid(_)));
}
