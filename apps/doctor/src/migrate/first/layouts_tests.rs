//! Tests the migration of rows stored before distributed buckets, from job ids to blob heads.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::super::migrate_output;
use super::super::tests::{read, write};
use super::*;
use crate::tests::fixtures::open_database;
use aruna_core::keyspaces::{
    BLOB_CLEANUP_KEYSPACE, BLOB_HEAD_KEYSPACE, BLOB_VERSIONS_KEYSPACE, COPY_WAIT_KEYSPACE,
    IRI_INDEX_KEYSPACE, PLAINTEXT_COPY_KEYSPACE, REFRESH_JOB_KEYSPACE, REPLICATION_JOB_KEYSPACE,
};
use aruna_core::structs::identity::auth::AuthContext;
use aruna_core::structs::identity::realm::RealmId;
use aruna_core::structs::placement::policy::attachment::{
    BULK_INTENT_KEYSPACE, POLICY_MUTATION_KEYSPACE, PolicyIntent, PolicyIntentOutcome,
    PolicyMutationParams, PolicyMutationRecord, PolicyRefMode,
};
use aruna_core::structs::storage::blob::{
    BackendLocation, BackendRef, BlobHeadKey, BlobVersion, BlobVersionState, CurrentVersionPointer,
    VersionKey, WriteOwner,
};
use aruna_core::structs::storage::distribution::OriginalEpoch;
use aruna_core::structs::storage::format::{EncodingClass, StoredFormat};
use aruna_core::structs::storage::replication_queue::ReplicationMode;
use aruna_core::structs::storage::replication_queue::{ReplicateScopeInput, ReplicateScopeTarget};
use aruna_core::user::id::UserId;
use commonstorage::KeyspaceOptions;
use serde::Serialize;
use std::collections::HashMap;
use std::time::SystemTime;
use ulid::Ulid;

#[test]
fn relays_distributed_rows() {
    // Each row stored before distributed buckets becomes its current encoding, a
    // replication job moves to its current key, and replaced queue and index rows go.
    let realm_id = RealmId([2; 32]);
    let head = CurrentVersionPointer::new(Ulid::from(1))
        .with_life(Some(Ulid::from(2)))
        .to_bytes()
        .unwrap();
    let job = job(ReplicateScopeTarget::Bucket);
    let job_key = blob_job_key(&job).unwrap().to_vec();
    let job_bytes = stored(&job);
    let work = BlobCleanupWork::ReconcileWrite {
        location: BackendLocation {
            backend: BackendRef::node_default(),
            storage_class: None,
            root: "/data".to_string(),
            storage_bucket: "b".to_string(),
            backend_path: "k".to_string(),
            ulid: Ulid::from(5),
            format: StoredFormat::default(),
            created_by: UserId::default(),
            created_at: SystemTime::UNIX_EPOCH,
            staging: false,
            partial: false,
            blob_size: 4,
            hashes: HashMap::new(),
        },
        owner: WriteOwner::Blob {
            blake3: [4; 32],
            realm_id,
            ttl_ms: 9,
            announce: true,
        },
    }
    .to_bytes()
    .unwrap();
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("db");
    let heads = vec![(b"head".as_slice(), head.clone())];
    write(&path, BLOB_HEAD_KEYSPACE, heads);
    let old_key = &job_key[..job_key.len() - 1];
    let old_job = job_bytes[..job_bytes.len() - 1].to_vec();
    write(&path, REPLICATION_JOB_KEYSPACE, vec![(old_key, old_job)]);
    let wait = |job: &[u8]| [[5; 24].as_slice(), job].concat();
    let old_wait = wait(old_key);
    write(&path, COPY_WAIT_KEYSPACE, vec![(&old_wait, vec![0])]);
    let consent = |job: &[u8]| [b"j".as_slice(), job].concat();
    let relationship = [b"r".as_slice(), &[6; 16]].concat();
    let old_consent = consent(old_key);
    let consents = vec![
        (old_consent.as_slice(), vec![1]),
        (relationship.as_slice(), vec![2]),
    ];
    write(&path, PLAINTEXT_COPY_KEYSPACE, consents);
    write(
        &path,
        BLOB_CLEANUP_KEYSPACE,
        vec![(b"work", work[..work.len() - 1].to_vec())],
    );
    let refreshes = vec![
        (b"v1job".as_slice(), vec![1]),
        (b"v2job".as_slice(), vec![2]),
    ];
    write(&path, REFRESH_JOB_KEYSPACE, refreshes);
    let iri = vec![
        ([7; 96].as_slice(), Vec::new()),
        ([8; 80].as_slice(), vec![9]),
    ];
    write(&path, IRI_INDEX_KEYSPACE, iri);

    let output = migrate_output(path.to_str().unwrap()).unwrap();

    // Heads stay exactly as stored.
    let heads = read(&path, BLOB_HEAD_KEYSPACE);
    assert_eq!(heads[b"head".as_slice()], head);
    let jobs = read(&path, REPLICATION_JOB_KEYSPACE);
    assert_eq!(jobs.keys().collect::<Vec<_>>(), vec![&job_key]);
    assert_eq!(migrated(&jobs[&job_key], &job), job);
    assert_eq!(read(&path, BLOB_CLEANUP_KEYSPACE)[b"work".as_slice()], work);
    let refreshes = read(&path, REFRESH_JOB_KEYSPACE);
    assert_eq!(refreshes.keys().collect::<Vec<_>>(), vec![b"v2job"]);
    let iri = read(&path, IRI_INDEX_KEYSPACE);
    assert_eq!(iri.keys().map(Vec::len).collect::<Vec<_>>(), vec![80]);
    let waits = read(&path, COPY_WAIT_KEYSPACE);
    assert_eq!(
        waits.into_iter().collect::<Vec<_>>(),
        vec![(wait(&job_key), vec![0])]
    );
    let consents = read(&path, PLAINTEXT_COPY_KEYSPACE);
    let expected = BTreeMap::from([(consent(&job_key), vec![1]), (relationship, vec![2])]);
    assert_eq!(consents, expected);
    assert_eq!(output.relaid_rows.values().sum::<usize>(), 4);
    assert_eq!(output.stale_rows_deleted.values().sum::<usize>(), 5);
    let again = migrate_output(path.to_str().unwrap()).unwrap();
    assert!(again.relaid_rows.is_empty() && again.stale_rows_deleted.is_empty());
}

/// A live replication job of `target`.
fn job(target: ReplicateScopeTarget) -> BlobJobRecord {
    let realm_id = RealmId([2; 32]);
    let input = ReplicateScopeInput {
        bucket: "data".to_string(),
        target,
        target_node_id: iroh::SecretKey::from_bytes(&[3; 32]).public(),
        auth_context: AuthContext {
            user_id: UserId::nil(realm_id),
            realm_id,
            path_restrictions: None,
            session: None,
        },
        replicate_delete_markers: true,
        mode: ReplicationMode::Live,
    };
    BlobJobRecord::new(input, None, 5, Ulid::generate())
}

/// The bytes alpha.200 stored for `job`: the record without its trailing job id.
fn stored(job: &BlobJobRecord) -> Vec<u8> {
    let bytes = job.to_bytes().unwrap();
    let id = postcard::to_allocvec(&job.job_id).unwrap().len();
    bytes[..bytes.len() - id].to_vec()
}

/// A migrated row with the original's job id, after checking that it got a fresh one.
fn migrated(bytes: &[u8], original: &BlobJobRecord) -> BlobJobRecord {
    let record = BlobJobRecord::from_bytes(bytes).unwrap();
    assert_ne!(record.job_id, original.job_id);
    BlobJobRecord {
        job_id: original.job_id,
        ..record
    }
}

#[test]
fn mints_job_ids() {
    // In one database, a current job stays, an alpha.200 job keeps its key, and a job from
    // before the member target moves with its wait row; both older ones get distinct ids.
    let current = job(ReplicateScopeTarget::Prefix("a/".to_string()));
    let recent = job(ReplicateScopeTarget::Prefix("b/".to_string()));
    let oldest = job(ReplicateScopeTarget::Prefix("c/".to_string()));
    let key = |job: &BlobJobRecord| blob_job_key(job).unwrap().to_vec();
    let old_key = key(&oldest)[..key(&oldest).len() - 1].to_vec();
    let old_bytes = stored(&oldest)[..stored(&oldest).len() - 1].to_vec();
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("db");
    let rows = [
        (key(&current), current.to_bytes().unwrap()),
        (key(&recent), stored(&recent)),
        (old_key.clone(), old_bytes),
    ];
    let rows = (rows.iter()).map(|(key, value)| (key.as_slice(), value.clone()));
    write(&path, REPLICATION_JOB_KEYSPACE, rows.collect());
    let wait = |job: &[u8]| [[5; 24].as_slice(), job].concat();
    write(&path, COPY_WAIT_KEYSPACE, vec![(&wait(&old_key), vec![0])]);

    migrate_output(path.to_str().unwrap()).unwrap();

    let jobs = read(&path, REPLICATION_JOB_KEYSPACE);
    assert_eq!(jobs.len(), 3);
    assert_eq!(jobs[&key(&current)], current.to_bytes().unwrap());
    assert_eq!(migrated(&jobs[&key(&recent)], &recent), recent);
    assert_eq!(migrated(&jobs[&key(&oldest)], &oldest), oldest);
    let ids = [&key(&recent), &key(&oldest)]
        .map(|key| BlobJobRecord::from_bytes(&jobs[key]).unwrap().job_id);
    assert_ne!(ids[0], ids[1]);
    let waits = read(&path, COPY_WAIT_KEYSPACE);
    assert_eq!(waits.keys().collect::<Vec<_>>(), vec![&wait(&key(&oldest))]);
    let again = migrate_output(path.to_str().unwrap()).unwrap();
    assert!(again.relaid_rows.is_empty() && again.stale_rows_deleted.is_empty());
    assert_eq!(read(&path, REPLICATION_JOB_KEYSPACE), jobs);
}

#[test]
fn restarts_cut_rebuild() {
    let temp = tempfile::tempdir().expect("temporary directory");
    let path = temp.path().join("db");
    let entries: Vec<(&[u8], Vec<u8>)> = vec![(USAGE_PROGRESS_KEY, vec![1, 2, 3])];
    write(&path, aruna_core::keyspaces::USAGE_STATS_KEYSPACE, entries);

    let output = migrate_output(path.to_str().unwrap()).unwrap();

    assert_eq!(output.stale_rows_deleted["usage_stats"], 1);
    let rows = read(&path, aruna_core::keyspaces::USAGE_STATS_KEYSPACE);
    assert!(!rows.contains_key(USAGE_PROGRESS_KEY));
    let again = migrate_output(path.to_str().unwrap()).unwrap();
    assert!(again.stale_rows_deleted.is_empty());
}

#[test]
fn pads_usage_snapshots() {
    // Snapshots from before the replica share gain a zero one; other usage rows stay.
    use aruna_core::structs::storage::usage::{
        UsageCounters, usage_global_key, usage_snapshot_key,
    };
    let temp = tempfile::tempdir().expect("temporary directory");
    let path = temp.path().join("db");
    let node_id = iroh::SecretKey::from_bytes(&[4; 32]).public();
    let snapshot = NodeUsageSnapshot {
        node_id,
        counters: UsageCounters {
            objects: 3,
            ..Default::default()
        },
        replicas: UsageCounters::default(),
        revisions: Default::default(),
    };
    let current = snapshot.to_bytes().unwrap();
    let share = (UsageCounters::default(), BTreeMap::<Ulid, u64>::new());
    let share = postcard::to_allocvec(&share).unwrap();
    let old = current[..current.len() - share.len()].to_vec();
    let global = usage_global_key(node_id);
    let group = usage_snapshot_key(Ulid::from_bytes([6; 16]), node_id);
    let entries: Vec<(&[u8], Vec<u8>)> = vec![
        (global.as_slice(), old.clone()),
        (group.as_slice(), old),
        (b"dirty/global", vec![7; 16]),
    ];
    write(&path, NODE_STATS_KEYSPACE, entries);

    let output = migrate_output(path.to_str().unwrap()).unwrap();

    assert_eq!(output.relaid_rows[NODE_STATS_KEYSPACE], 2);
    let rows = read(&path, NODE_STATS_KEYSPACE);
    assert_eq!(rows[&global], current);
    assert_eq!(rows[&group], current);
    assert_eq!(rows[b"dirty/global".as_slice()], vec![7; 16]);
    let again = migrate_output(path.to_str().unwrap()).unwrap();
    assert!(again.relaid_rows.is_empty());
}

#[test]
fn upgrades_blob_heads() {
    #[derive(Serialize)]
    struct Head2(Ulid, u64);
    #[derive(Serialize)]
    struct Head3(Ulid, u64, OriginalEpoch);

    let v_live2 = Ulid::from_bytes([1; 16]);
    let v_live3 = Ulid::from_bytes([2; 16]);
    let v_del3 = Ulid::from_bytes([3; 16]);
    let v_cur4 = Ulid::from_bytes([4; 16]);
    let life4 = Ulid::from_bytes([5; 16]);

    let live_version = |state: BlobVersionState| {
        BlobVersion {
            created_at: SystemTime::UNIX_EPOCH,
            created_by: UserId::default(),
            state,
            metadata: HashMap::new(),
            published_by: None,
            placement_policies: Vec::new(),
            original_epoch: OriginalEpoch::default(),
            generation: 1,
            identity: None,
            origin: None,
            hop: None,
        }
        .to_bytes()
        .unwrap()
    };
    let mat_state = BlobVersionState::Materialized {
        blob_hash: [7; 32],
        backend: BackendRef::node_default(),
        encoding: EncodingClass::Raw,
        source: None,
    };

    let key2 = BlobHeadKey::new("b", "live2").to_bytes().unwrap();
    let key3 = BlobHeadKey::new("b", "live3").to_bytes().unwrap();
    let key_del = BlobHeadKey::new("b", "del3").to_bytes().unwrap();
    let key4 = BlobHeadKey::new("b", "cur4").to_bytes().unwrap();
    let cur4_bytes = CurrentVersionPointer::new(v_cur4)
        .with_life(Some(life4))
        .to_bytes()
        .unwrap();

    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("db");
    write(
        &path,
        BLOB_VERSIONS_KEYSPACE,
        vec![
            (
                &VersionKey::new("b", "live2", v_live2).to_bytes().unwrap(),
                live_version(mat_state.clone()),
            ),
            (
                &VersionKey::new("b", "live3", v_live3).to_bytes().unwrap(),
                live_version(mat_state),
            ),
            (
                &VersionKey::new("b", "del3", v_del3).to_bytes().unwrap(),
                live_version(BlobVersionState::Deleted),
            ),
        ],
    );
    write(
        &path,
        BLOB_HEAD_KEYSPACE,
        vec![
            (
                key2.as_slice(),
                postcard::to_allocvec(&Head2(v_live2, 2)).unwrap(),
            ),
            (
                key3.as_slice(),
                postcard::to_allocvec(&Head3(v_live3, 4, OriginalEpoch(3))).unwrap(),
            ),
            (
                key_del.as_slice(),
                postcard::to_allocvec(&Head3(v_del3, 6, OriginalEpoch::default())).unwrap(),
            ),
            (key4.as_slice(), cur4_bytes.clone()),
        ],
    );

    let full_head = CurrentVersionPointer::new_with_generation(v_live3, 4)
        .with_epoch(OriginalEpoch(3))
        .with_life(Some(life4));
    let mutation = PolicyMutationRecord {
        mutation_id: Ulid::from_bytes([8; 16]),
        params: PolicyMutationParams {
            bucket: "b".to_string(),
            key: "live3".to_string(),
            expected_head: full_head.clone(),
            bucket_identity: (
                Ulid::from_bytes([9; 16]),
                SystemTime::UNIX_EPOCH,
                UserId::default(),
            ),
            target_refs: Vec::new(),
            mode: PolicyRefMode::Union,
        },
        successor_version_id: v_live3,
        effective_refs: Vec::new(),
        materialized: true,
    };
    let intent = PolicyIntent {
        operation_id: Ulid::from_bytes([10; 16]),
        key: "live3".to_string(),
        observed_head: full_head.clone(),
        successor_version_id: v_live3,
        outcome: PolicyIntentOutcome::Planned,
    };
    let old_head3 = postcard::to_allocvec(&Head3(v_live3, 4, OriginalEpoch(3))).unwrap();
    let cut = postcard::to_allocvec(&full_head).unwrap();
    let patch = |raw: Vec<u8>| {
        let pos = raw
            .windows(cut.len())
            .position(|part| part == cut.as_slice())
            .unwrap();
        [&raw[..pos], old_head3.as_slice(), &raw[pos + cut.len()..]].concat()
    };
    let old_mutation = patch(mutation.to_bytes().unwrap());
    let old_intent = patch(intent.to_bytes().unwrap());

    write(&path, POLICY_MUTATION_KEYSPACE, vec![(b"m", old_mutation)]);
    write(&path, BULK_INTENT_KEYSPACE, vec![(b"i", old_intent)]);

    let output = migrate_output(path.to_str().unwrap()).unwrap();

    assert_eq!(output.relaid_rows.get(BLOB_HEAD_KEYSPACE), Some(&3));
    assert_eq!(output.relaid_rows.get(POLICY_MUTATION_KEYSPACE), Some(&1));
    assert_eq!(output.relaid_rows.get(BULK_INTENT_KEYSPACE), Some(&1));

    let heads = read(&path, BLOB_HEAD_KEYSPACE);
    let got2 = CurrentVersionPointer::from_bytes(&heads[&key2]).unwrap();
    assert_eq!(
        (got2.version_id, got2.generation, got2.epoch, got2.life_id),
        (v_live2, 2, OriginalEpoch::default(), Some(v_live2))
    );
    let got3 = CurrentVersionPointer::from_bytes(&heads[&key3]).unwrap();
    assert_eq!(
        (got3.version_id, got3.generation, got3.epoch, got3.life_id),
        (v_live3, 4, OriginalEpoch(3), Some(v_live3))
    );
    let got_del = CurrentVersionPointer::from_bytes(&heads[&key_del]).unwrap();
    assert_eq!(
        (got_del.version_id, got_del.generation, got_del.life_id),
        (v_del3, 6, None)
    );
    assert_eq!(heads[&key4], cur4_bytes);

    let mut expected_mutation = mutation;
    expected_mutation.params.expected_head.life_id = None;
    assert_eq!(
        PolicyMutationRecord::from_bytes(&read(&path, POLICY_MUTATION_KEYSPACE)[b"m".as_slice()])
            .unwrap(),
        expected_mutation
    );
    let mut expected_intent = intent;
    expected_intent.observed_head.life_id = None;
    assert_eq!(
        PolicyIntent::from_bytes(&read(&path, BULK_INTENT_KEYSPACE)[b"i".as_slice()]).unwrap(),
        expected_intent
    );

    let again = migrate_output(path.to_str().unwrap()).unwrap();
    assert!(again.relaid_rows.is_empty());
}

#[test]
fn batches_blob_heads() {
    #[derive(Serialize)]
    struct Head2(Ulid, u64);
    #[derive(Serialize)]
    struct Head3(Ulid, u64, OriginalEpoch);

    let v1 = Ulid::from_bytes([11; 16]);
    let v2 = Ulid::from_bytes([12; 16]);
    let v3 = Ulid::from_bytes([13; 16]);
    let v4 = Ulid::from_bytes([14; 16]);
    let v5 = Ulid::from_bytes([15; 16]);
    let life5 = Ulid::from_bytes([16; 16]);

    let k1 = BlobHeadKey::new("b", "k1").to_bytes().unwrap();
    let k2 = BlobHeadKey::new("b", "k2").to_bytes().unwrap();
    let k3 = BlobHeadKey::new("b", "k3").to_bytes().unwrap();
    let k4 = BlobHeadKey::new("b", "k4").to_bytes().unwrap();
    let k5 = BlobHeadKey::new("b", "k5").to_bytes().unwrap();
    let cur5 = CurrentVersionPointer::new(v5)
        .with_life(Some(life5))
        .to_bytes()
        .unwrap();

    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("db");
    write(
        &path,
        BLOB_HEAD_KEYSPACE,
        vec![
            (k1.as_slice(), postcard::to_allocvec(&Head2(v1, 1)).unwrap()),
            (
                k2.as_slice(),
                postcard::to_allocvec(&Head3(v2, 2, OriginalEpoch(1))).unwrap(),
            ),
            (
                k3.as_slice(),
                postcard::to_allocvec(&Head3(v3, 3, OriginalEpoch::default())).unwrap(),
            ),
            (k4.as_slice(), postcard::to_allocvec(&Head2(v4, 4)).unwrap()),
            (k5.as_slice(), cur5.clone()),
        ],
    );
    let deleted = HashSet::from([VersionKey::new("b", "k3", v3).to_bytes().unwrap()]);

    let db = open_database(&path);
    let heads = db
        .keyspace(BLOB_HEAD_KEYSPACE, KeyspaceOptions::default())
        .unwrap();

    assert_eq!(blob_head_batches(&db, &heads, &deleted, 2).unwrap(), 4);
    assert_eq!(blob_head_batches(&db, &heads, &deleted, 2).unwrap(), 0);
    drop(heads);
    drop(db);

    let stored = read(&path, BLOB_HEAD_KEYSPACE);
    assert_eq!(
        CurrentVersionPointer::from_bytes(&stored[&k1])
            .unwrap()
            .life_id,
        Some(v1)
    );
    assert_eq!(
        CurrentVersionPointer::from_bytes(&stored[&k2])
            .unwrap()
            .life_id,
        Some(v2)
    );
    assert_eq!(
        CurrentVersionPointer::from_bytes(&stored[&k3])
            .unwrap()
            .life_id,
        None
    );
    assert_eq!(
        CurrentVersionPointer::from_bytes(&stored[&k4])
            .unwrap()
            .life_id,
        Some(v4)
    );
    assert_eq!(stored[&k5], cur5);
}
