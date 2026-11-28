//! Tests the batched rewrite of rows whose record gained trailing fields.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::super::tests::{read, write};
use super::super::{migrate, migrate_output};
use super::*;
use crate::error::CliError;
use aruna_core::document::{
    DocumentChange, DocumentChangeKind, DocumentOutboxEvent, DocumentOutboxRecord,
    DocumentSyncRevision, DocumentTarget,
};
use aruna_core::id::NodeId;
use aruna_core::secrets::{SecretName, SecretScope};
use aruna_core::structs::execution::harvest::{HarvestSelector, HarvestSource};
use aruna_core::structs::execution::job::identity::JobId;
use aruna_core::structs::identity::admin_audit::{
    AdminAuditAction, AdminAuditRecord, PluginAudit, SecretAudit,
};
use aruna_core::structs::identity::realm::RealmId;
use aruna_core::structs::placement::record::{FIRST_GRANTABLE_HANDLE, PlacementRef};
use aruna_core::structs::storage::mirror_repair::{SyncMirrorIntent, SyncMirrorRecord};
use aruna_core::structs::storage::replication::ArunaArn;
use aruna_core::structs::sync_relationship::{
    SyncMode, SyncRelationship, SyncState, SyncStatusSnapshot,
};
use aruna_core::structured_id::{BucketId, PlacementHandle};
use aruna_core::task::{PersistedTaskTimer, TaskKey};
use aruna_core::types::GroupId;
use aruna_core::user::id::UserId;
use aruna_storage::task_timers::NO_ADMISSION;
use fjall::KeyspaceCreateOptions;
use serde::Deserialize;
use std::path::Path;
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use ulid::Ulid;

const REALM: RealmId = RealmId([1; 32]);

fn user(seed: u64) -> UserId {
    UserId::local(Ulid::from_parts(seed, seed.into()), REALM)
}

/// An admin audit row as stored before `secret`.
#[derive(Serialize)]
struct OldAudit {
    audit_id: Ulid,
    action: AdminAuditAction,
    actor: UserId,
    target: UserId,
    group_id: Option<GroupId>,
    session_id: Option<String>,
}

fn old_audit(seed: u64) -> Vec<u8> {
    postcard::to_allocvec(&OldAudit {
        audit_id: Ulid::from_parts(seed, 2),
        action: AdminAuditAction::RestrictedTokenIssued,
        actor: user(1),
        target: user(1),
        group_id: Some(Ulid::from_parts(3, 3)),
        session_id: Some("session".to_string()),
    })
    .expect("old row encodes")
}

/// An admin audit row as stored before `plugin`, with its `secret`.
#[derive(Serialize)]
struct SecretOnly {
    audit_id: Ulid,
    action: AdminAuditAction,
    actor: UserId,
    target: UserId,
    group_id: Option<GroupId>,
    session_id: Option<String>,
    secret: Option<SecretAudit>,
}

fn secret_only() -> Vec<u8> {
    let record = secret_audit(Some(Ulid::from_parts(6, 6)));
    postcard::to_allocvec(&SecretOnly {
        audit_id: record.audit_id,
        action: record.action,
        actor: record.actor,
        target: record.target,
        group_id: record.group_id,
        session_id: record.session_id,
        secret: record.secret,
    })
    .expect("row before plugin encodes")
}

/// An admin audit row as alpha.188 stored it: the secret row, then its `plugin`.
fn plugin_row() -> Vec<u8> {
    let plugin = PluginAudit {
        plugin: "announcer".to_string(),
        version: "0.1.0".to_string(),
        install_id: Ulid::from_parts(7, 7),
    };
    let record = secret_audit(Some(Ulid::from_parts(8, 8)));
    let head = SecretOnly {
        audit_id: Ulid::from_parts(9, 9),
        action: AdminAuditAction::PluginInstalled,
        actor: record.actor,
        target: record.target,
        group_id: record.group_id,
        session_id: record.session_id,
        secret: record.secret,
    };
    postcard::to_allocvec(&(head, Some(plugin))).expect("row before secret_use encodes")
}

fn secret_audit(write_id: Option<Ulid>) -> AdminAuditRecord {
    let secret = SecretAudit {
        scope: SecretScope::User(user(1)),
        name: SecretName::try_from("catalog-key".to_string()).expect("name"),
        incarnation: Some(Ulid::from_parts(4, 4)),
        write_id,
    };
    AdminAuditRecord::for_secret(
        ulid::Ulid::from_parts(1, 3),
        AdminAuditAction::SecretRead,
        user(1),
        secret,
    )
}

#[test]
fn audit_gains_secret() {
    let current = secret_audit(Some(Ulid::from_parts(5, 5)))
        .to_bytes()
        .expect("current row encodes");
    let ended = secret_audit(None).to_bytes().expect("row encodes");
    // A current row cut inside its `secret`, before `write_id`, and one with a byte too many.
    let cut = ended[..ended.len() - 3].to_vec();
    let longer = [current.as_slice(), &[0]].concat();
    let temp = tempfile::tempdir().expect("temporary directory");
    let path = temp.path().join("db");
    let database = path.to_str().expect("path");
    let rows = vec![
        (b"old".as_slice(), old_audit(1)),
        (b"secret".as_slice(), secret_only()),
        (b"plugin".as_slice(), plugin_row()),
        (b"current".as_slice(), current.clone()),
        (b"cut".as_slice(), cut.clone()),
        (b"longer".as_slice(), longer.clone()),
    ];
    write(&path, ADMIN_AUDIT_KEYSPACE, rows);
    let output = migrate_output(database).expect("migration runs");
    assert_eq!(
        (output.audit_rows_scanned, output.audit_rows_rewritten),
        (6, 3)
    );
    assert_eq!(output.unknown_rows.len(), 2);
    assert!(output.unknown_rows[0].starts_with("admin_audit/"));
    let stored = read(&path, ADMIN_AUDIT_KEYSPACE);
    let migrated = AdminAuditRecord::from_bytes(&stored[b"old".as_slice()]).expect("decodes");
    assert_eq!(migrated.session_id.as_deref(), Some("session"));
    assert_eq!(migrated.secret, None);
    // A row missing only `plugin` keeps its secret.
    let kept = AdminAuditRecord::from_bytes(&stored[b"secret".as_slice()]).expect("decodes");
    assert_eq!(
        kept.secret.and_then(|secret| secret.write_id),
        Some(Ulid::from_parts(6, 6))
    );
    assert_eq!((kept.plugin, kept.secret_use), (None, None));
    // An alpha.188 row keeps both its secret and its plugin and gains no use.
    let both = AdminAuditRecord::from_bytes(&stored[b"plugin".as_slice()]).expect("decodes");
    assert_eq!(
        both.plugin.map(|plugin| plugin.install_id),
        Some(Ulid::from_parts(7, 7))
    );
    let write_id = both.secret.and_then(|secret| secret.write_id);
    assert_eq!(
        (write_id, both.secret_use),
        (Some(Ulid::from_parts(8, 8)), None)
    );
    assert_eq!(stored[b"current".as_slice()], current);
    assert_eq!(
        (&stored[b"cut".as_slice()], &stored[b"longer".as_slice()]),
        (&cut, &longer)
    );
    let again = migrate_output(database).expect("migration repeats");
    assert_eq!(again.audit_rows_rewritten, 0);
}

#[test]
fn harvest_gains_job() {
    let mut source = HarvestSource::new(
        Ulid::from_parts(1, 1),
        Ulid::from_parts(2, 2),
        Ulid::from_parts(3, 3),
        "oai".to_string(),
        "/harvest".to_string(),
        HarvestSelector {
            set: Some("set".to_string()),
            metadata_prefix: None,
        },
        Some(60_000),
        UNIX_EPOCH + Duration::from_secs(5),
        user(4),
    );
    let ended = source.to_bytes().expect("source encodes");
    // The row ends with `last_job: None`, one zero byte the old shape lacked.
    let old = ended[..ended.len() - 1].to_vec();
    let mut running = source.clone();
    let handle = PlacementHandle::new(FIRST_GRANTABLE_HANDLE).expect("handle");
    let bucket = BucketId::new(0).expect("bucket");
    running.last_job = Some(JobId::from_parts(1, handle, bucket, 9).expect("job id"));
    let current = running.to_bytes().expect("source encodes");
    let temp = tempfile::tempdir().expect("temporary directory");
    let path = temp.path().join("db");
    let database = path.to_str().expect("path");
    let rows = vec![
        (b"old".as_slice(), old),
        (b"current".as_slice(), current.clone()),
    ];
    write(&path, HARVEST_SOURCE_KEYSPACE, rows);
    let output = migrate_output(database).expect("migration runs");
    assert_eq!(output.harvest_sources_rewritten, 1);
    let stored = read(&path, HARVEST_SOURCE_KEYSPACE);
    let migrated = HarvestSource::from_bytes(&stored[b"old".as_slice()]).expect("decodes");
    source.last_job = None;
    assert_eq!(migrated, source);
    assert_eq!(stored[b"current".as_slice()], current);
}

/// A pending mirror repair as stored before `rollback`.
#[derive(Serialize)]
struct OldMirror {
    relationship: SyncRelationship,
    intent: SyncMirrorIntent,
    due_at_ms: u64,
    attempts: u32,
    last_error: Option<String>,
}

fn node(seed: u8) -> NodeId {
    iroh::SecretKey::from_bytes(&[seed; 32]).public()
}

fn relationship(seed: u8) -> SyncRelationship {
    SyncRelationship {
        id: Ulid::from_bytes([seed; 16]),
        source: ArunaArn::s3_bucket(REALM, node(3), "source").expect("source"),
        target: ArunaArn::s3_bucket(REALM, node(4), "target").expect("target"),
        mode: SyncMode::Continuous,
        reference_handling: Default::default(),
        reference_serving: false,
        replicate_deletes: true,
        created_by: user(5),
        created_at: SystemTime::UNIX_EPOCH,
        state: SyncState::Enabled,
        status: SyncStatusSnapshot::default(),
    }
}

#[test]
fn mirror_gains_rollback() {
    let old = OldMirror {
        relationship: relationship(2),
        intent: SyncMirrorIntent::Delete,
        due_at_ms: 9,
        attempts: 3,
        last_error: Some("target unreachable".to_string()),
    };
    let rolled = SyncMirrorRecord {
        relationship: relationship(6),
        intent: SyncMirrorIntent::Reconcile,
        due_at_ms: 1,
        attempts: 0,
        last_error: None,
        rollback: true,
    };
    let current = postcard::to_allocvec(&rolled).expect("current row encodes");
    let temp = tempfile::tempdir().expect("temporary directory");
    let path = temp.path().join("db");
    let database = path.to_str().expect("path");
    let rows = vec![
        (
            [2; 16].as_slice(),
            postcard::to_allocvec(&old).expect("old row encodes"),
        ),
        ([6; 16].as_slice(), current.clone()),
    ];
    write(&path, MIRROR_REPAIR_KEYSPACE, rows);
    let output = migrate_output(database).expect("migration runs");
    assert_eq!(
        (
            output.mirror_repairs_scanned,
            output.mirror_repairs_rewritten
        ),
        (2, 1)
    );
    let stored = read(&path, MIRROR_REPAIR_KEYSPACE);
    let migrated: SyncMirrorRecord =
        postcard::from_bytes(&stored[[2; 16].as_slice()]).expect("decodes");
    let expected = SyncMirrorRecord {
        relationship: old.relationship,
        intent: old.intent,
        due_at_ms: old.due_at_ms,
        attempts: old.attempts,
        last_error: old.last_error,
        rollback: false,
    };
    assert_eq!(migrated, expected);
    assert_eq!(stored[[6; 16].as_slice()], current);
}

fn audit_rows(path: &Path) -> (OptimisticTxDatabase, OptimisticTxKeyspace) {
    let db = OptimisticTxDatabase::builder(path)
        .open()
        .expect("database opens");
    let keyspace = db
        .keyspace(ADMIN_AUDIT_KEYSPACE, KeyspaceCreateOptions::default)
        .expect("keyspace opens");
    (db, keyspace)
}

/// Writes five admin audit rows in the shape before `secret`.
fn old_rows(path: &Path) {
    let keys: Vec<[u8; 1]> = (0..5).map(|key| [key]).collect();
    let rows = keys
        .iter()
        .zip(1..)
        .map(|(key, seed)| (key.as_slice(), old_audit(seed)))
        .collect();
    write(path, ADMIN_AUDIT_KEYSPACE, rows);
}

#[test]
fn resumes_partial_run() {
    let temp = tempfile::tempdir().expect("temporary directory");
    let path = temp.path().join("db");
    old_rows(&path);
    let mut unknown = Vec::new();
    {
        // One committed batch stands for a run stopped after its first commit.
        let (db, keyspace) = audit_rows(&path);
        let mut first = Counts::default();
        let after = next_batch::<AdminAuditRecord>(
            &db,
            &keyspace,
            AUDIT,
            (None, 2),
            &mut first,
            &mut unknown,
        )
        .expect("batch runs");
        assert_eq!((after, first.rewritten), (Some(vec![1]), 2));
    }
    assert!(unknown.is_empty());
    let database = path.to_str().expect("path");
    let output = migrate_output(database).expect("migration resumes");
    assert_eq!(
        (output.audit_rows_scanned, output.audit_rows_rewritten),
        (5, 3)
    );
    let stored = read(&path, ADMIN_AUDIT_KEYSPACE);
    assert!(
        stored
            .values()
            .all(|value| AdminAuditRecord::from_bytes(value).is_ok())
    );
    let again = migrate_output(database).expect("migration repeats");
    assert_eq!(
        (again.audit_rows_scanned, again.audit_rows_rewritten),
        (5, 0)
    );
}

#[test]
fn spans_several_batches() {
    let temp = tempfile::tempdir().expect("temporary directory");
    let path = temp.path().join("db");
    old_rows(&path);
    let mut unknown = Vec::new();
    let (db, keyspace) = audit_rows(&path);
    let counts =
        batched::<AdminAuditRecord>(&db, &keyspace, AUDIT, 2, &mut unknown).expect("batches run");
    assert_eq!(
        counts,
        Counts {
            scanned: 5,
            rewritten: 5
        }
    );
    assert!(unknown.is_empty());
}

#[derive(Debug, PartialEq, Serialize, Deserialize)]
struct Grown {
    id: u8,
    older: Option<u8>,
    newest: Option<u8>,
}

#[test]
fn older_values_kept() {
    const LAYOUTS: &[Layout] = &[&[("Grown", 2)], &[("Grown", 1)]];
    let older = postcard::to_allocvec(&(1u8, Some(7u8))).expect("row encodes");
    let grown = |older, newest| {
        Row::Older(Grown {
            id: 1,
            older,
            newest,
        })
    };
    assert_eq!(classify::<Grown>(&older, LAYOUTS), grown(Some(7), None));
    let first = postcard::to_allocvec(&1u8).expect("row encodes");
    assert_eq!(classify::<Grown>(&first, LAYOUTS), grown(None, None));
    let current = postcard::to_allocvec(&(1u8, Some(7u8), None::<u8>)).expect("row encodes");
    assert_eq!(classify::<Grown>(&current, LAYOUTS), Row::Current);
    let longer = [current.as_slice(), &[0]].concat();
    assert_eq!(classify::<Grown>(&longer, LAYOUTS), Row::Unknown);
}

#[tokio::test]
async fn unknown_rows_fail() {
    let temp = tempfile::tempdir().expect("temporary directory");
    let path = temp.path().join("db");
    write(
        &path,
        ADMIN_AUDIT_KEYSPACE,
        vec![(b"broken".as_slice(), vec![0xff; 3])],
    );
    let database = path.to_str().expect("path").to_string();
    let result = migrate(database, None).await;
    assert!(matches!(result, Err(CliError::UnknownRows(1))));
    assert_eq!(
        read(&path, ADMIN_AUDIT_KEYSPACE)[b"broken".as_slice()],
        vec![0xff; 3]
    );
}

/// A queued document publish as alpha.159 stored it, before `incarnation`.
#[derive(Serialize)]
struct OldOutbox {
    outbox_id: Ulid,
    node_id: NodeId,
    target: DocumentTarget,
    peers: Vec<NodeId>,
    event: DocumentOutboxEvent,
    placement: PlacementRef,
    generation: u64,
    updated_at: u64,
    allow_genesis: bool,
}

fn queued(seed: u8, incarnation: Option<Ulid>) -> DocumentOutboxRecord {
    let change = DocumentChange {
        base: None,
        current: DocumentSyncRevision {
            generation: 1,
            event_id: Ulid::from_bytes([seed; 16]),
            actor: node(seed),
            updated_at_ms: 1,
        },
        kind: DocumentChangeKind::Delete,
        placement: PlacementRef::NIL,
    };
    DocumentOutboxRecord {
        outbox_id: Ulid::from_bytes([seed; 16]),
        node_id: node(seed),
        target: DocumentTarget::WatchInterest {
            realm_id: REALM,
            node_id: node(seed),
        },
        peers: vec![node(9)],
        event: DocumentOutboxEvent::Delete { change },
        placement: PlacementRef::NIL,
        generation: 3,
        updated_at: 4,
        allow_genesis: true,
        incarnation,
    }
}

// An alpha.159 publish gains no incarnation, as a first write has none; a current row stays,
// and a second run rewrites nothing.
#[test]
fn outbox_gains_incarnation() {
    let record = queued(6, None);
    let old = OldOutbox {
        outbox_id: record.outbox_id,
        node_id: record.node_id,
        target: record.target.clone(),
        peers: record.peers.clone(),
        event: record.event.clone(),
        placement: record.placement,
        generation: record.generation,
        updated_at: record.updated_at,
        allow_genesis: record.allow_genesis,
    };
    let old = postcard::to_allocvec(&old).expect("old row encodes");
    let newer = queued(7, Some(Ulid::from_parts(8, 8)));
    let current = postcard::to_allocvec(&newer).expect("current row encodes");
    let temp = tempfile::tempdir().expect("temporary directory");
    let path = temp.path().join("db");
    let database = path.to_str().expect("path");
    let rows = vec![
        (b"old".as_slice(), old),
        (b"current".as_slice(), current.clone()),
    ];
    write(&path, SYNC_OUTBOX_KEYSPACE, rows);

    let output = migrate_output(database).expect("migration runs");
    assert_eq!(output.outbox_incarnations_rewritten, 1);
    let stored = read(&path, SYNC_OUTBOX_KEYSPACE);
    let bytes = &stored[b"old".as_slice()];
    let migrated: DocumentOutboxRecord = postcard::from_bytes(bytes).expect("row decodes");
    assert_eq!(migrated, record);
    assert_eq!(stored[b"current".as_slice()], current);

    let again = migrate_output(database).expect("migration repeats");
    assert_eq!(again.outbox_incarnations_rewritten, 0);
    assert_eq!(read(&path, SYNC_OUTBOX_KEYSPACE), stored);
}

/// A persisted timer as alpha.159 stored it, before `admission`.
#[derive(Serialize)]
struct OldTimer {
    key: TaskKey,
    due_unix_millis: u64,
}

// An alpha.159 timer gains no admission, so the restore arms it under that admission and its
// firing deletes the row; a second run rewrites nothing.
#[test]
fn timer_gains_admission() {
    let key = TaskKey::MaintainRanges;
    let old = OldTimer {
        key: key.clone(),
        due_unix_millis: 5,
    };
    let row = key.storage_key().expect("timer key encodes");
    let temp = tempfile::tempdir().expect("temporary directory");
    let path = temp.path().join("db");
    let database = path.to_str().expect("path");
    let old = postcard::to_allocvec(&old).expect("old timer encodes");
    write(&path, TASK_TIMER_KEYSPACE, vec![(row.as_ref(), old)]);

    let output = migrate_output(database).expect("migration runs");
    assert_eq!((output.timers_scanned, output.timers_rewritten), (1, 1));
    let stored = read(&path, TASK_TIMER_KEYSPACE);
    let bytes = &stored[row.as_ref()];
    let timer: PersistedTaskTimer = postcard::from_bytes(bytes).expect("timer decodes");
    let expected = PersistedTaskTimer {
        key,
        due_unix_millis: 5,
        admission: NO_ADMISSION,
    };
    assert_eq!(timer, expected);

    let again = migrate_output(database).expect("migration repeats");
    assert_eq!(again.timers_rewritten, 0);
    assert_eq!(read(&path, TASK_TIMER_KEYSPACE), stored);
}

/// A workflow task row as alpha.214 stored it, before `command`, `image` and `image_digest`.
#[derive(Serialize)]
struct Alpha214Task {
    run_id: Ulid,
    task_id: u64,
    task_key: String,
    step: String,
    name: String,
    state: aruna_core::structs::execution::workflow_run::RunState,
    attempt: u32,
    index: Option<u64>,
    child_job_id: Option<JobId>,
    node_id: Option<NodeId>,
    mode: Option<String>,
    cached: bool,
    cache_key: Option<String>,
    deterministic: Option<bool>,
    staged_bytes: Option<u64>,
    cpu_seconds: Option<f64>,
    max_rss_bytes: Option<u64>,
    started_at_ms: Option<u64>,
    finished_at_ms: Option<u64>,
    exit_code: Option<i32>,
    error: Option<String>,
    inputs: Vec<aruna_core::structs::execution::workflow_run::RunFile>,
    outputs: Vec<aruna_core::structs::execution::workflow_run::RunFile>,
    stdout_tail: Vec<u8>,
    stderr_tail: Vec<u8>,
}

#[test]
fn tasks_gain_command() {
    use aruna_core::structs::execution::workflow_run::{
        RunFile, RunState, WorkflowTaskRecord, task_key,
    };

    let run_id = Ulid::from_parts(10, 1);
    let node_id = iroh::SecretKey::from_bytes(&[4; 32]).public();
    let empty_old = Alpha214Task {
        run_id,
        task_id: 1,
        task_key: "key-1".into(),
        step: "align".into(),
        name: "run-1-1".into(),
        state: RunState::Queued,
        attempt: 1,
        index: None,
        child_job_id: None,
        node_id: None,
        mode: None,
        cached: false,
        cache_key: None,
        deterministic: None,
        staged_bytes: None,
        cpu_seconds: None,
        max_rss_bytes: None,
        started_at_ms: None,
        finished_at_ms: None,
        exit_code: None,
        error: None,
        inputs: Vec::new(),
        outputs: Vec::new(),
        stdout_tail: Vec::new(),
        stderr_tail: Vec::new(),
    };
    let input_file = RunFile {
        name: "reads.fq".into(),
        bucket: Some("raw".into()),
        key: Some("reads.fq".into()),
        version_id: Some("v1".into()),
        node_id: Some(node_id),
        size: Some(42),
        digest: Some("sha256:aa".into()),
    };
    let populated_old = Alpha214Task {
        run_id,
        task_id: 2,
        task_key: "key-2".into(),
        step: "qc".into(),
        name: "run-2-1".into(),
        state: RunState::Succeeded,
        attempt: 1,
        index: Some(0),
        child_job_id: Some(JobId::from_bytes([1u8; 16])),
        node_id: Some(node_id),
        mode: Some("local".into()),
        cached: true,
        cache_key: Some("cache-2".into()),
        deterministic: Some(true),
        staged_bytes: Some(128),
        cpu_seconds: Some(1.5),
        max_rss_bytes: Some(4096),
        started_at_ms: Some(100),
        finished_at_ms: Some(250),
        exit_code: Some(0),
        error: None,
        inputs: vec![input_file.clone()],
        outputs: vec![input_file.clone()],
        stdout_tail: b"ok\n".to_vec(),
        stderr_tail: b"warn\n".to_vec(),
    };

    let key1 = task_key(run_id, 1);
    let key2 = task_key(run_id, 2);
    let raw1 = postcard::to_allocvec(&empty_old).expect("empty task encodes");
    let raw2 = postcard::to_allocvec(&populated_old).expect("populated task encodes");
    assert!(WorkflowTaskRecord::from_bytes(&raw1).is_err());
    assert!(WorkflowTaskRecord::from_bytes(&raw2).is_err());

    let temp = tempfile::tempdir().expect("temporary directory");
    let path = temp.path().join("db");
    let database = path.to_str().expect("path");
    write(
        &path,
        WORKFLOW_TASK_KEYSPACE,
        vec![(key1.as_ref(), raw1), (key2.as_ref(), raw2)],
    );

    let output = migrate_output(database).expect("migration runs");
    assert_eq!(
        (
            output.workflow_tasks_scanned,
            output.workflow_tasks_rewritten
        ),
        (2, 2)
    );
    let stored = read(&path, WORKFLOW_TASK_KEYSPACE);
    let migrated1 = WorkflowTaskRecord::from_bytes(&stored[key1.as_ref()]).expect("task 1");
    assert_eq!((migrated1.task_id, migrated1.step.as_str()), (1, "align"));
    assert!(migrated1.inputs.is_empty());
    assert!(migrated1.command.is_empty());
    assert_eq!((migrated1.image, migrated1.image_digest), (None, None));

    let migrated2 = WorkflowTaskRecord::from_bytes(&stored[key2.as_ref()]).expect("task 2");
    assert_eq!(migrated2.inputs, vec![input_file.clone()]);
    assert_eq!(migrated2.outputs, vec![input_file]);
    assert_eq!(migrated2.stdout_tail, b"ok\n");
    assert_eq!(migrated2.stderr_tail, b"warn\n");
    assert_eq!(migrated2.exit_code, Some(0));
    assert!(migrated2.command.is_empty());
    assert_eq!((migrated2.image, migrated2.image_digest), (None, None));

    let again = migrate_output(database).expect("migration repeats");
    assert_eq!(again.workflow_tasks_rewritten, 0);
    assert_eq!(read(&path, WORKFLOW_TASK_KEYSPACE), stored);
}
