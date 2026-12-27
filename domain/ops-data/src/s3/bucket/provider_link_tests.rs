//! Tests what a bucket delete does to coverage counts, member purges and provider buckets.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::*;
use aruna_core::structs::storage::backend_import::PLAIN_PATTERN;
use aruna_core::structs::storage::cleanup::CleanupStrategy;
use aruna_core::structs::storage::format::Compression;
use aruna_core::structs::storage::group_backend::GroupBackendKind;
use aruna_core::user::id::UserId;
use std::time::SystemTime;
use ulid::Ulid;

const GROUP: Ulid = Ulid::from_parts(1, 1);
const BACKEND: Ulid = Ulid::from_parts(2, 2);

fn bucket() -> Value {
    let info = BucketInfo {
        group_id: GROUP,
        created_at: SystemTime::UNIX_EPOCH,
        created_by: UserId::default(),
        cors_configuration: None,
        storage_routing: Vec::new(),
        placement_policies: Vec::new(),
        placement_policy_generation: 0,
        compression: Compression::Off,
        distribution: None,
    };
    info.to_bytes().unwrap().into()
}

fn rule() -> BackendImport {
    BackendImport {
        import_id: Ulid::from_parts(3, 3),
        group_id: GROUP,
        backend_id: BACKEND,
        backend_prefix: "team-a-x/".to_string(),
        bucket: "x".to_string(),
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
    }
}

fn storage(mode: &str) -> Value {
    let public = [
        ("endpoint", "https://s3.example.test"),
        ("bucket_template", "team-a-{bucket}"),
        ("bucket_delete", mode),
        ("bucket:team-a-x", "created"),
        ("bucket:team-a-x-2", "created"),
    ];
    let record = GroupStorage {
        backend_id: BACKEND,
        group_id: GROUP,
        name: "tenant".to_string(),
        kind: GroupBackendKind::S3,
        public_config: public
            .iter()
            .map(|(key, value)| (key.to_string(), value.to_string()))
            .collect(),
        created_at: SystemTime::UNIX_EPOCH,
        updated_at: SystemTime::UNIX_EPOCH,
        created_by: UserId::default(),
        disabled: false,
        cleanup: CleanupStrategy::Retain,
    };
    record.to_bytes().unwrap().into()
}

fn empty() -> IoResult {
    IoResult::Page {
        rows: Vec::new(),
        next: None,
    }
}

fn call(turn: Turn) -> IoCall {
    match turn {
        Ok(Next::Call(call)) => call,
        other => panic!("expected a call, got {other:?}"),
    }
}

/// Whether `calls` wake the task `key`.
fn wakes(calls: &[IoCall], key: TaskKey) -> bool {
    calls.iter().any(|call| {
        matches!(call, IoCall::Effect(effect)
            if matches!(&**effect, Effect::Task(TaskEffect::ShortenTimer { key: woken, .. })
                if *woken == key))
    })
}

/// Deletes bucket `x` linked to `team-a-x`; answers the link writes, the deletes and the
/// calls after the commit.
type Deleted = (
    Vec<(&'static str, Key, Value)>,
    Vec<(&'static str, Key)>,
    Vec<IoCall>,
);

fn delete(mode: &str) -> Deleted {
    delete_links(mode, &[rule()])
}

fn delete_links(mode: &str, links: &[BackendImport]) -> Deleted {
    let mut operation = DeleteBucketOperation::new("x".to_string());
    operation.first().unwrap();
    let read = IoResult::Values(vec![Some(bucket()), None]);
    operation.next(read).unwrap();
    for _ in 0..5 {
        operation.next(empty()).unwrap();
    }
    operation.next(IoResult::Values(vec![None])).unwrap();
    let rows = links
        .iter()
        .map(|link| (link.key(), link.to_bytes().unwrap().into()))
        .collect();
    operation.next(IoResult::Page { rows, next: None }).unwrap();
    let read = IoResult::Values(vec![Some(storage(mode))]);
    let IoCall::Write(writes) = call(operation.next(read)) else {
        panic!("expected the link writes");
    };
    // The markers and retirement rows of a table bucket are paged first; none here.
    operation.next(IoResult::Done).unwrap();
    operation.next(empty()).unwrap();
    let IoCall::Delete(deletes) = call(operation.next(empty())) else {
        panic!("expected the deletes");
    };
    operation.next(IoResult::Done).unwrap();
    operation.next(IoResult::Done).unwrap();
    // The bucket's delete trail is queued for removal with the delete.
    let IoCall::Write(trail) = call(operation.next(IoResult::Done)) else {
        panic!("expected the trail drop");
    };
    let [(key_space, _, value)] = trail.as_slice() else {
        panic!("expected one trail row, got {trail:?}");
    };
    assert_eq!(*key_space, BLOB_CLEANUP_KEYSPACE);
    let work = BlobCleanupWork::from_bytes(value).unwrap();
    assert!(matches!(work, BlobCleanupWork::DropTrail { bucket: Some(ref b), .. } if b == "x"));
    let Ok(Next::Then { calls, .. }) = operation.next(IoResult::Done) else {
        panic!("expected the end of the delete");
    };
    (writes, deletes, calls)
}

// The coverage count and its queue entry go with the bucket, so a bucket created again under
// the name never reports its predecessor's totals.
#[test]
fn drops_coverage_count() {
    let (_, deletes, _) = delete("keep");
    for space in [COVERAGE_COUNT_KEYSPACE, COUNT_QUEUE_KEYSPACE] {
        let dropped =
            (deletes.iter()).any(|(key_space, key)| *key_space == space && &key[..] == b"x");
        assert!(dropped, "{space} keeps the deleted bucket's row");
    }
}

/// Members of the serving realm each get one bucket deletion record, drained after commit.
#[test]
fn queues_member_purges() {
    let realm = RealmId([1; 32]);
    let node_id = iroh::SecretKey::from_bytes(&[3; 32]).public();
    let (first, second) = (
        UserId::new(Ulid::from_parts(5, 1), realm),
        UserId::new(Ulid::from_parts(5, 2), realm),
    );
    let foreign = UserId::new(Ulid::from_parts(5, 3), RealmId([2; 32]));
    let mut document = GroupAuthorizationDocument::default_group_doc(first, realm, GROUP);
    for role in document.roles.values_mut() {
        role.assigned_users.extend([first, second, foreign]);
    }
    let actor = aruna_core::structs::identity::auth::Actor {
        node_id,
        user_id: first,
        realm_id: realm,
    };
    let mut operation =
        DeleteBucketOperation::new("x".to_string()).purge_notices(Some((node_id, realm)));
    operation.group_id = Some(GROUP);
    operation.state = DeleteBucketState::QueueTrail;

    let IoCall::Read(reads) = call(operation.next(IoResult::Done)) else {
        panic!("expected the group read");
    };
    let [(key_space, key)] = reads.as_slice() else {
        panic!("expected one read, got {reads:?}");
    };
    assert_eq!(
        (*key_space, key.as_ref()),
        (AUTH_KEYSPACE, &GROUP.to_bytes()[..])
    );
    let document = Some(document.to_bytes(&actor).unwrap().into());
    let IoCall::Write(writes) = call(operation.next(IoResult::Values(vec![document]))) else {
        panic!("expected the outbox rows");
    };
    let mut recipients: Vec<UserId> = writes
        .iter()
        .map(|(_, _, value)| {
            let row = NotificationOutboxRecord::from_bytes(value).unwrap();
            let expected = NotificationKind::BucketDeleted {
                bucket: "x".to_string(),
                node_id,
                group_id: GROUP,
            };
            assert_eq!(row.record.kind, expected);
            row.record.recipient
        })
        .collect();
    recipients.sort();
    assert_eq!(recipients, vec![first, second]);
    let Ok(Next::Then { calls, .. }) = operation.next(IoResult::Done) else {
        panic!("expected the end of the delete");
    };
    let drain = IoCall::from(schedule_drain_effect());
    assert!(calls.contains(&drain), "{calls:?}");
}

/// The provider bucket the link's removal mark still has to delete.
fn mark_cleanup(writes: &[(&'static str, Key, Value)]) -> Option<ProviderCleanup> {
    let (_, _, value) = writes
        .iter()
        .find(|(space, ..)| *space == IMPORT_REMOVAL_KEYSPACE)
        .unwrap();
    RemovalMark::from_bytes(value).unwrap().cleanup
}

#[test]
fn deletes_empty_provider() {
    let (writes, deletes, calls) = delete("delete_empty");
    assert!(deletes.contains(&(BACKEND_IMPORT_KEYSPACE, rule().key())));
    assert!(deletes.contains(&(IMPORT_DISCOVERY_KEYSPACE, rule().key())));
    let marker = (RENAME_MOVE_KEYSPACE, b"x".to_vec().into());
    assert!(deletes.contains(&marker));
    let total = (RENAME_TOTAL_KEYSPACE, b"x".to_vec().into());
    assert!(deletes.contains(&total));
    let job = (LINKED_JOB_KEYSPACE, b"x".to_vec().into());
    assert!(deletes.contains(&job));
    let record = writes
        .iter()
        .find(|(space, ..)| *space == STORAGE_BACKEND_KEYSPACE)
        .map(|(_, _, value)| GroupStorage::from_bytes(value).unwrap())
        .unwrap();
    // The state fences new links until the mark deleted the bucket.
    assert_eq!(record.bucket_state("team-a-x"), Some(BUCKET_DELETING));
    let cleanup = ProviderCleanup {
        backend_id: BACKEND,
        bucket: "team-a-x".to_string(),
    };
    assert_eq!(mark_cleanup(&writes), Some(cleanup));
    assert!(wakes(&calls, TaskKey::RunBackendImports));
}

#[test]
fn deletes_every_link() {
    // A bucket with several provider buckets marks each for removal, and nothing about their
    // limits is left for a later bucket of the name.
    let mut second = rule();
    second.import_id = Ulid::from_parts(4, 4);
    second.backend_prefix = "team-a-x-2/".to_string();
    let (writes, deletes, _) = delete_links("delete_empty", &[rule(), second.clone()]);
    for link in [rule(), second] {
        assert!(deletes.contains(&(BACKEND_IMPORT_KEYSPACE, link.key())));
        let count = count_key(link.import_id);
        assert!(deletes.contains(&(IMPORT_COUNT_KEYSPACE, count)));
        let mark = Key::from(link.import_id.to_bytes().to_vec());
        let (_, _, value) = writes
            .iter()
            .find(|(space, key, _)| (*space, key) == (IMPORT_REMOVAL_KEYSPACE, &mark))
            .unwrap();
        let cleanup = RemovalMark::from_bytes(value).unwrap().cleanup.unwrap();
        assert_eq!(Some(cleanup.bucket.as_str()), link.mapped_bucket());
    }
    let limits = (BUCKET_OVERFLOW_KEYSPACE, overflow_key(GROUP, "x"));
    assert_eq!(deletes.iter().filter(|row| **row == limits).count(), 1);
}

// A folder of the provider bucket that a rule of another bucket uses keeps the provider bucket.
#[test]
fn shared_provider_stays() {
    let mut other = rule();
    other.import_id = Ulid::from_parts(4, 4);
    (other.bucket, other.backend_prefix) = ("y".to_string(), "team-a-x/raw/".to_string());
    let (writes, deletes, _) = delete_links("delete_empty", &[rule(), other.clone()]);
    assert!(deletes.contains(&(BACKEND_IMPORT_KEYSPACE, rule().key())));
    assert!(!deletes.contains(&(BACKEND_IMPORT_KEYSPACE, other.key())));
    assert_eq!(mark_cleanup(&writes), None);
}

#[test]
fn keeps_provider_bucket() {
    let (writes, deletes, _) = delete("keep");
    // The link goes either way; the provider bucket and its record stay.
    assert!(deletes.contains(&(BACKEND_IMPORT_KEYSPACE, rule().key())));
    let rows = writes.iter();
    assert!(
        !rows
            .clone()
            .any(|(space, ..)| *space == STORAGE_BACKEND_KEYSPACE)
    );
    assert_eq!(mark_cleanup(&writes), None);
}
