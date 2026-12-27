//! Tests that legacy job exports, sessions, hashed inputs and later job kinds are re-encoded.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::{LegacyExportResult, LegacyExportSpec, LegacyJob, LegacyPayload, LegacyResult};
use crate::migrate::first::migrate_output;
use crate::migrate::first::tests::{read, write};
use aruna_core::id::NodeId;
use aruna_core::keyspaces::{JOB_KEYSPACE, JOB_STATE_KEYSPACE};
use aruna_core::structs::execution::job::identity::{JobId, JobState};
use aruna_core::structs::execution::job::input::{
    CapturedInput, ExecutionSpec, ExportOmissionCounts, ExportRoCrateResult, ExportRoCrateSpec,
    ImportMetadataTarget, ImportRoCrateSource, ImportRoCrateSpec, ImportRoCrateTarget,
    InputContent, JobPayload, RoCrateLimits,
};
use aruna_core::structs::execution::job::local::{
    JobProgress, JobRecord, JobResultPayload, job_record_key,
};
use aruna_core::structs::identity::auth::AuthContext;
use aruna_core::structs::identity::realm::RealmId;
use aruna_core::structs::placement::policy::PlacementPolicyRef;
use aruna_core::structs::secondary_id::RegisterIdentifiersSpec;
use aruna_core::structs::storage::backend_import::BackendImportSpec;
use aruna_core::structs::storage::storage_purge::{StoragePurgeScope, StoragePurgeSpec};
use aruna_core::user::id::UserId;
use aruna_ops_work::jobs::export::ExportCheckpoint;
use aruna_ops_work::jobs::import::ImportCheckpoint;
use serde::Serialize;
use tempfile::tempdir;
use ulid::Ulid;

const REALM: RealmId = RealmId([1u8; 32]);

fn auth() -> AuthContext {
    AuthContext {
        user_id: UserId::nil(REALM),
        realm_id: REALM,
        path_restrictions: None,
        session: None,
    }
}

/// A finished export in the current shape, the one the legacy row must become.
fn export_job(job_id: JobId) -> JobRecord {
    let mut record = JobRecord::new(
        job_id,
        JobPayload::ExportRoCrate(ExportRoCrateSpec {
            selection: None,
            destination: None,
            auth_context: auth(),
            document_id: Ulid::from_bytes([2u8; 16]),
            limits: RoCrateLimits::default(),
        }),
        UserId::nil(REALM),
        iroh::SecretKey::from_bytes(&[8u8; 32]).public(),
        5,
        5,
        Some(b"export-key".to_vec()),
    );
    record.state = JobState::Succeeded;
    record.result = Some(JobResultPayload::ExportRoCrate(ExportRoCrateResult {
        repository: None,
        artifact: None,
        included: 3,
        omitted: ExportOmissionCounts::default(),
        report_digest: [9u8; 32],
    }));
    record
}

/// The same export as origin/main stored it.
fn legacy_job(record: JobRecord) -> LegacyJob {
    let JobPayload::ExportRoCrate(spec) = record.payload else {
        panic!("an export job");
    };
    let Some(JobResultPayload::ExportRoCrate(result)) = record.result else {
        panic!("an export result");
    };
    LegacyJob {
        job_id: record.job_id,
        payload: LegacyPayload::ExportRoCrate(LegacyExportSpec {
            auth_context: spec.auth_context,
            document_id: spec.document_id,
            limits: spec.limits,
        }),
        state: record.state,
        created_by: record.created_by,
        owner_node_id: record.owner_node_id,
        created_at_ms: record.created_at_ms,
        started_at_ms: record.started_at_ms,
        updated_at_ms: record.updated_at_ms,
        due_at_ms: record.due_at_ms,
        finished_at_ms: record.finished_at_ms,
        attempts: record.attempts,
        next_attempt_epoch: record.next_attempt_epoch,
        has_run: record.has_run,
        last_error: record.last_error,
        progress: record.progress,
        cancel_requested: record.cancel_requested,
        claim: record.claim,
        dedup_key: record.dedup_key,
        result: Some(LegacyResult::ExportRoCrate(LegacyExportResult {
            artifact: result.artifact,
            included: result.included,
            omitted: result.omitted,
            report_digest: result.report_digest,
        })),
        execution_class: record.execution_class,
        plan_digest: record.plan_digest,
        attempt_intent: record.attempt_intent,
        workspace_bucket: record.workspace_bucket,
        workspace_mode: record.workspace_mode,
        captured_inputs: record.captured_inputs,
        report_digest: record.report_digest,
        retention_ms: record.retention_ms,
        locally_exhausted: record.locally_exhausted,
    }
}

fn import_job(job_id: JobId) -> JobRecord {
    JobRecord::new(
        job_id,
        JobPayload::ImportRoCrate(ImportRoCrateSpec {
            auth_context: auth(),
            source: ImportRoCrateSource::Upload {
                upload_id: Ulid::from_bytes([3u8; 16]),
            },
            target: ImportRoCrateTarget {
                bucket: "target".to_string(),
                prefix: "crate".to_string(),
            },
            metadata: ImportMetadataTarget {
                group_id: Ulid::from_bytes([4u8; 16]),
                path: "crate".to_string(),
                public: false,
            },
            limits: RoCrateLimits::default(),
            document_id: Ulid::from_bytes([5u8; 16]),
        }),
        UserId::nil(REALM),
        iroh::SecretKey::from_bytes(&[8u8; 32]).public(),
        5,
        5,
        None,
    )
}

#[test]
fn rewrites_legacy_exports() {
    // Export records and results gain empty repository fields, both checkpoint
    // shapes gain their defaults and other rows stay as they are.
    let temp = tempdir().unwrap();
    let path = temp.path().join("db");
    let export_id = JobId::from_bytes([1u8; 16]);
    let import_id = JobId::from_bytes([2u8; 16]);
    let current = export_job(export_id);
    let legacy = postcard::to_allocvec(&legacy_job(current.clone())).unwrap();
    let import = import_job(import_id).to_bytes().unwrap();
    write(
        &path,
        JOB_KEYSPACE,
        vec![
            (&job_record_key(export_id), legacy),
            (&job_record_key(import_id), import.clone()),
        ],
    );
    let export_state = postcard::to_allocvec(&ExportCheckpoint::default()).unwrap();
    let import_state = postcard::to_allocvec(&ImportCheckpoint::default()).unwrap();
    // Origin/main lacked the leading ten and the trailing two default bytes.
    let legacy_export = export_state[10..].to_vec();
    let legacy_import = import_state[..import_state.len() - 2].to_vec();
    write(
        &path,
        JOB_STATE_KEYSPACE,
        vec![
            (&export_id.to_bytes(), legacy_export),
            (&import_id.to_bytes(), legacy_import),
            (b"plan", vec![1, 2, 3]),
        ],
    );

    let output = migrate_output(path.to_str().unwrap()).unwrap();

    assert_eq!((output.jobs_scanned, output.jobs_rewritten), (2, 1));
    assert_eq!(
        (output.checkpoints_scanned, output.checkpoints_rewritten),
        (2, 2)
    );
    let jobs = read(&path, JOB_KEYSPACE);
    let migrated = JobRecord::from_bytes(&jobs[job_record_key(export_id).as_ref()]).unwrap();
    assert_eq!(migrated, current);
    assert_eq!(jobs[job_record_key(import_id).as_ref()], import);
    let states = read(&path, JOB_STATE_KEYSPACE);
    assert_eq!(states[export_id.to_bytes().as_slice()], export_state);
    assert_eq!(states[import_id.to_bytes().as_slice()], import_state);
    assert_eq!(states[b"plan".as_slice()], vec![1, 2, 3]);

    let again = migrate_output(path.to_str().unwrap()).unwrap();
    assert_eq!((again.jobs_rewritten, again.checkpoints_rewritten), (0, 0));
}

/// `bytes` with the one occurrence of `from` replaced by `to`.
/// `record` as releases before the local admission stored it: without that field and the
/// session, its last fields.
fn unadmitted(record: &JobRecord) -> Vec<u8> {
    let bytes = record.to_bytes().unwrap();
    bytes[..bytes.len() - 2].to_vec()
}

fn splice(bytes: &[u8], from: &[u8], to: &[u8]) -> Vec<u8> {
    let at = bytes
        .windows(from.len())
        .position(|window| window == from)
        .unwrap();
    [&bytes[..at], to, &bytes[at + from.len()..]].concat()
}

#[test]
fn rewrites_old_sessions() {
    // Sessions stored without the display name, or without the linked login, in records of
    // those releases without the local admission, gain empty fields; the plan digest and the
    // dedup row follow the rewritten payload.
    use aruna_core::keyspaces::DEDUP_INDEX_KEYSPACE;
    use aruna_core::structs::execution::job::local::{encode_dedup_value, parse_dedup_value};
    use aruna_core::structs::identity::auth::{SessionKind, SessionRef};
    let temp = tempdir().unwrap();
    let path = temp.path().join("db");
    let session = SessionRef {
        sid: Ulid::from_bytes([6u8; 16]).to_string(),
        kind: SessionKind::Portal,
        name: None,
        via: None,
    };
    let full = postcard::to_allocvec(&session).unwrap();
    let (mut jobs, mut dedup, mut current) = (Vec::new(), Vec::new(), Vec::new());
    // The layout of main lacks both fields; the layout before linked logins lacks one.
    for (seed, kept) in [(1u8, full.len() - 2), (2, full.len() - 1)] {
        let job_id = JobId::from_bytes([seed; 16]);
        let mut record = import_job(job_id);
        let JobPayload::ImportRoCrate(spec) = &mut record.payload else {
            panic!("an import job");
        };
        spec.auth_context.session = Some(session.clone());
        let payload = postcard::to_allocvec(&record.payload).unwrap();
        let old_payload = splice(&payload, &full, &full[..kept]);
        let old_digest = *blake3::hash(&old_payload).as_bytes();
        record.plan_digest = Some(old_digest);
        let stored = splice(&unadmitted(&record), &full, &full[..kept]);
        jobs.push((job_record_key(job_id).to_vec(), stored));
        dedup.push((vec![seed], encode_dedup_value(job_id, old_digest)));
        record.plan_digest = Some(record.payload.plan_digest());
        current.push(record);
    }
    fn rows(rows: &[(Vec<u8>, Vec<u8>)]) -> Vec<(&[u8], Vec<u8>)> {
        rows.iter()
            .map(|(key, value)| (key.as_slice(), value.clone()))
            .collect()
    }
    write(&path, JOB_KEYSPACE, rows(&jobs));
    write(&path, DEDUP_INDEX_KEYSPACE, rows(&dedup));

    let output = migrate_output(path.to_str().unwrap()).unwrap();

    assert_eq!((output.jobs_rewritten, output.job_dedup_rewritten), (2, 2));
    let stored_jobs = read(&path, JOB_KEYSPACE);
    let stored_dedup = read(&path, DEDUP_INDEX_KEYSPACE);
    for (seed, record) in [1u8, 2].into_iter().zip(&current) {
        let key = job_record_key(record.job_id).to_vec();
        assert_eq!(JobRecord::from_bytes(&stored_jobs[&key]).unwrap(), *record);
        let (job_id, digest) = parse_dedup_value(&stored_dedup[&vec![seed]]).unwrap();
        assert_eq!((job_id, Some(digest)), (record.job_id, record.plan_digest));
    }
    let again = migrate_output(path.to_str().unwrap()).unwrap();
    assert_eq!((again.jobs_rewritten, again.job_dedup_rewritten), (0, 0));
}

/// `CapturedInput` as alpha.134 stored it.
#[derive(Serialize)]
struct OldInput {
    destination_key: String,
    source_node_id: NodeId,
    version_id: Ulid,
    blake3: [u8; 32],
    bytes: u64,
    policies: Vec<PlacementPolicyRef>,
}

fn execution(group_id: Ulid) -> ExecutionSpec {
    ExecutionSpec {
        group_id,
        name: None,
        description: None,
        tags: Default::default(),
        image: "alpine".to_string(),
        entrypoint: None,
        command: vec!["true".to_string()],
        workdir: None,
        env: Default::default(),
        resources: Default::default(),
        executor_constraint: None,
        inputs: Vec::new(),
        file_outputs: Vec::new(),
        workspace_outputs: Vec::new(),
        output_prefixes: Vec::new(),
        collision_policy: Default::default(),
        backend: None,
        target_node_id: None,
        table_job: None,
    }
}

#[test]
fn rewrites_hashed_inputs() {
    // An alpha.134 execution kept its progress without a pause and its inputs with a plain
    // hash. It gains both, its inputs take the execution's group, and a second run is a no-op.
    let temp = tempdir().unwrap();
    let path = temp.path().join("db");
    let group = Ulid::from_bytes([7u8; 16]);
    let node = iroh::SecretKey::from_bytes(&[8u8; 32]).public();
    let job_id = JobId::from_bytes([3u8; 16]);
    let policies = vec![PlacementPolicyRef {
        policy_id: Ulid::from_bytes([6u8; 16]),
        digest: [7u8; 32],
    }];
    let old_input = OldInput {
        destination_key: "inputs/table.csv".to_string(),
        source_node_id: node,
        version_id: Ulid::from_bytes([4u8; 16]),
        blake3: [5u8; 32],
        bytes: 42,
        policies: policies.clone(),
    };
    let input = CapturedInput {
        destination_key: old_input.destination_key.clone(),
        source_node_id: node,
        version_id: old_input.version_id,
        content: InputContent::Blake3([5u8; 32]),
        bytes: 42,
        policies,
        source_group_id: group,
        public: false,
        link: None,
        source_pin: None,
        served_by: None,
        database: None,
        releases: Vec::new(),
        releases_complete: false,
        grant: None,
    };
    let payload = JobPayload::Execution(execution(group));
    let mut record = JobRecord::new(job_id, payload, UserId::nil(REALM), node, 5, 5, None);
    record.progress = JobProgress::new("alpha-files");
    record.captured_inputs = vec![input.clone()];
    // Alpha.134 lacked the trailing pause byte and wrote each input in its older shape.
    let progress = postcard::to_allocvec(&record.progress).unwrap();
    let unpaused = &progress[..progress.len() - 1];
    let stored = splice(&unadmitted(&record), &progress, unpaused);
    let new_input = postcard::to_allocvec(&input).unwrap();
    let stored = splice(
        &stored,
        &new_input,
        &postcard::to_allocvec(&old_input).unwrap(),
    );
    write(&path, JOB_KEYSPACE, vec![(&job_record_key(job_id), stored)]);

    let output = migrate_output(path.to_str().unwrap()).unwrap();

    assert_eq!((output.jobs_scanned, output.jobs_rewritten), (1, 1));
    let jobs = read(&path, JOB_KEYSPACE);
    let migrated = JobRecord::from_bytes(&jobs[job_record_key(job_id).as_ref()]).unwrap();
    assert_eq!(migrated, record);
    let again = migrate_output(path.to_str().unwrap()).unwrap();
    assert_eq!(again.jobs_rewritten, 0);
    assert_eq!(read(&path, JOB_KEYSPACE), jobs);
}

#[test]
fn rewrites_later_kinds() {
    // Identifier registrations, backend imports and file purges of alpha.134 differ from the
    // current shape only by the missing pause byte, and gain it.
    let temp = tempdir().unwrap();
    let path = temp.path().join("db");
    let node = iroh::SecretKey::from_bytes(&[8u8; 32]).public();
    let group = Ulid::from_bytes([7u8; 16]);
    let identifiers = JobPayload::RegisterIdentifiers(RegisterIdentifiersSpec {
        document_id: Ulid::from_bytes([2u8; 16]),
        identifiers: Vec::new(),
        auth_context: auth(),
    });
    let import = JobPayload::BackendImport(BackendImportSpec {
        auth_context: auth(),
        node_id: node,
        group_id: group,
        import_id: Ulid::from_bytes([3u8; 16]),
    });
    let purge = JobPayload::StoragePurgeFiles(StoragePurgeSpec {
        scope: StoragePurgeScope::Bucket {
            bucket: "linked".to_string(),
        },
        group_id: group,
        auth_context: auth(),
        node_id: node,
    });
    let results = [
        Some(JobResultPayload::Identifiers { changed: true }),
        Some(JobResultPayload::BackendImport {
            imported: 4,
            skipped: 1,
            failed: 0,
        }),
        None,
    ];
    let mut records = Vec::new();
    let mut rows = Vec::new();
    let payloads = [identifiers, import, purge].into_iter().zip(results);
    for (seed, (payload, result)) in (1u8..).zip(payloads) {
        let job_id = JobId::from_bytes([seed; 16]);
        let mut record = JobRecord::new(job_id, payload, UserId::nil(REALM), node, 5, 5, None);
        record.progress = JobProgress::new("later-kinds");
        record.result = result;
        let progress = postcard::to_allocvec(&record.progress).unwrap();
        let unpaused = &progress[..progress.len() - 1];
        let stored = splice(&unadmitted(&record), &progress, unpaused);
        rows.push((job_record_key(job_id), stored));
        records.push(record);
    }
    let entries = rows
        .iter()
        .map(|(key, value)| (key.as_ref(), value.clone()));
    write(&path, JOB_KEYSPACE, entries.collect());

    let output = migrate_output(path.to_str().unwrap()).unwrap();

    assert_eq!((output.jobs_scanned, output.jobs_rewritten), (3, 3));
    let jobs = read(&path, JOB_KEYSPACE);
    for record in &records {
        let key = job_record_key(record.job_id);
        assert_eq!(JobRecord::from_bytes(&jobs[key.as_ref()]).unwrap(), *record);
    }
    let again = migrate_output(path.to_str().unwrap()).unwrap();
    assert_eq!(again.jobs_rewritten, 0);
    assert_eq!(read(&path, JOB_KEYSPACE), jobs);
}

// A job of layout 1 and the read grant of its input gain an empty session; the rest keeps its
// bytes, the plan digest included, and a second run changes nothing.
#[test]
fn sessionless_jobs_rewritten() {
    use crate::migrate::first::tests::strip;
    use aruna_core::structs::execution::job::family::SubmissionId;
    use aruna_core::structs::storage::read_grant::{GrantScope, READ_OPERATION, ReadGrant};
    use aruna_core::structs::storage::replication::VersionedObjectArn;

    let temp = tempdir().unwrap();
    let path = temp.path().join("db");
    let holder = iroh::SecretKey::from_bytes(&[9u8; 32]);
    let node = iroh::SecretKey::from_bytes(&[8u8; 32]).public();
    let group = Ulid::from_bytes([7u8; 16]);
    let version = Ulid::from_bytes([6u8; 16]);
    let grant = ReadGrant {
        realm_id: REALM,
        issuer: holder.public(),
        submission_id: SubmissionId([5u8; 32]),
        user_id: UserId::nil(REALM),
        restrictions: None,
        scope: GrantScope::Version(VersionedObjectArn {
            realm_id: REALM,
            node_id: holder.public(),
            bucket: "data".to_string(),
            key: "table.csv".to_string(),
            version,
        }),
        operations: vec![READ_OPERATION.to_string()],
        expires_at: 99,
        session: None,
    };
    let input = CapturedInput {
        destination_key: "inputs/table.csv".to_string(),
        source_node_id: holder.public(),
        version_id: version,
        content: InputContent::Blake3([5u8; 32]),
        bytes: 42,
        policies: Vec::new(),
        source_group_id: group,
        public: false,
        link: None,
        source_pin: None,
        served_by: None,
        database: None,
        releases: Vec::new(),
        releases_complete: false,
        grant: Some(grant.clone().sign(&holder).unwrap()),
    };
    let job_id = JobId::from_bytes([3u8; 16]);
    let payload = JobPayload::Execution(execution(group));
    let mut record = JobRecord::new(job_id, payload, UserId::nil(REALM), node, 5, 5, None);
    record.captured_inputs = vec![input];
    // Layout 1 stored no session in the record or in its grants, each one's last field.
    let bytes = record.to_bytes().unwrap();
    let grant_bytes = postcard::to_allocvec(&grant).unwrap();
    let stored = strip(&bytes[..bytes.len() - 1], &grant_bytes, 1);
    write(&path, JOB_KEYSPACE, vec![(&job_record_key(job_id), stored)]);

    let output = migrate_output(path.to_str().unwrap()).unwrap();

    assert_eq!((output.jobs_scanned, output.jobs_rewritten), (1, 1));
    let jobs = read(&path, JOB_KEYSPACE);
    let migrated = JobRecord::from_bytes(&jobs[job_record_key(job_id).as_ref()]).unwrap();
    assert_eq!(migrated, record);
    let again = migrate_output(path.to_str().unwrap()).unwrap();
    assert_eq!(again.jobs_rewritten, 0);
    assert_eq!(read(&path, JOB_KEYSPACE), jobs);
}

/// The one hash a fixture location holds before [`with_hashes`] splices in the seven.
const MARKER: &str = "splice-marker";

/// An export artifact whose location holds only the marker hash.
fn artifact() -> aruna_core::structs::execution::job::input::ArtifactRef {
    use aruna_core::structs::execution::job::input::ArtifactRef;
    use aruna_core::structs::storage::blob::{BackendLocation, BackendRef};
    use aruna_core::structs::storage::format::StoredFormat;

    ArtifactRef {
        location: BackendLocation {
            backend: BackendRef::node_default(),
            storage_class: Some("STANDARD".to_string()),
            root: "/data".to_string(),
            storage_bucket: "aruna".to_string(),
            backend_path: "exports/crate.zip".to_string(),
            ulid: Ulid::from_bytes([6u8; 16]),
            format: StoredFormat::default(),
            created_by: UserId::nil(REALM),
            created_at: std::time::SystemTime::UNIX_EPOCH,
            staging: false,
            partial: false,
            blob_size: 4_096,
            hashes: std::collections::HashMap::from([(MARKER.to_string(), vec![0xab; 3])]),
        },
        blake3: [1u8; 32],
        size: 4_096,
        expires_at_ms: 9_000,
    }
}

/// `row` with the marker hash replaced by the seven hashes a normal write stores, in a fixed
/// order; a map encodes them again in an order of its own.
fn with_hashes(row: &[u8]) -> Vec<u8> {
    use aruna_core::structs::checksum::{
        HASH_BLAKE3, HASH_CRC32, HASH_CRC32C, HASH_CRC64NVME, HASH_MD5, HASH_SHA1, HASH_SHA256,
    };

    // A slice encodes with its length, as a map does; an array would not.
    let marker = postcard::to_allocvec(&[(MARKER, vec![0xabu8; 3])][..]).unwrap();
    let seven = [
        (HASH_BLAKE3, vec![1u8; 32]),
        (HASH_CRC32, vec![2; 4]),
        (HASH_CRC32C, vec![3; 4]),
        (HASH_CRC64NVME, vec![4; 8]),
        (HASH_SHA1, vec![5; 20]),
        (HASH_SHA256, vec![6; 32]),
        (HASH_MD5, vec![7; 16]),
    ];
    splice(row, &marker, &postcard::to_allocvec(&seven[..]).unwrap())
}

#[test]
fn keeps_hashed_locations() {
    // Rows whose location keeps the seven hashes in an order a map need not repeat read whole:
    // current ones stay, the cleanup row gains its flag, nothing is unknown, a rerun changes none.
    use aruna_core::keyspaces::BLOB_CLEANUP_KEYSPACE;
    use aruna_core::structs::storage::blob::{BlobCleanupWork, WriteOwner};

    let temp = tempdir().unwrap();
    let path = temp.path().join("db");
    let export_id = JobId::from_bytes([1u8; 16]);
    let mut record = export_job(export_id);
    let Some(JobResultPayload::ExportRoCrate(result)) = &mut record.result else {
        panic!("an export job holds an export result");
    };
    result.artifact = Some(artifact());
    let job = with_hashes(&record.to_bytes().unwrap());
    // The artifact is the checkpoint's last field, empty by default.
    let empty = postcard::to_allocvec(&ExportCheckpoint::default()).unwrap();
    let filled = postcard::to_allocvec(&Some(artifact())).unwrap();
    let state = with_hashes(&[&empty[..empty.len() - 1], filled.as_slice()].concat());
    let owner = WriteOwner::Blob {
        blake3: [4u8; 32],
        realm_id: REALM,
        ttl_ms: 9,
        announce: true,
    };
    let location = artifact().location;
    let work = BlobCleanupWork::ReconcileWrite { location, owner };
    let work = with_hashes(&work.to_bytes().unwrap());
    // Before the announced flag a cleanup row ended with the field before it.
    let old_work = work[..work.len() - 1].to_vec();
    write(
        &path,
        JOB_KEYSPACE,
        vec![(&job_record_key(export_id), job.clone())],
    );
    write(
        &path,
        JOB_STATE_KEYSPACE,
        vec![(&export_id.to_bytes(), state.clone())],
    );
    write(&path, BLOB_CLEANUP_KEYSPACE, vec![(b"work", old_work)]);
    let rows = || {
        let keyspaces = [JOB_KEYSPACE, JOB_STATE_KEYSPACE, BLOB_CLEANUP_KEYSPACE];
        keyspaces.map(|name| read(&path, name))
    };

    let first = migrate_output(path.to_str().unwrap()).unwrap();
    let after = rows();
    let second = migrate_output(path.to_str().unwrap()).unwrap();

    assert_eq!(
        (first.unknown_rows.len(), second.unknown_rows.len()),
        (0, 0)
    );
    assert_eq!((first.jobs_rewritten, first.checkpoints_rewritten), (0, 0));
    assert_eq!(after[0][job_record_key(export_id).as_ref()], job);
    assert_eq!(after[1][export_id.to_bytes().as_slice()], state);
    assert_eq!(after[2][b"work".as_slice()], work);
    assert_eq!(rows(), after);
}
