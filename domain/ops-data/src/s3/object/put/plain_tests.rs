//! Tests plain path writes: unique paths, import row guards, intents and foreign files.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::super::{PutObjectConfig, PutObjectInput, PutObjectResult};
use super::*;

use crate::s3::object::delete::DeleteIfMatch;
use crate::s3::object::put::test::{asked, event, read_spaces, values, written};
use aruna_core::calls::{ChildOutcome, IoError};
use aruna_core::id_mint::IdMint;
use aruna_core::keyspaces::{
    BLOB_CLEANUP_KEYSPACE, BLOB_LOCATIONS_KEYSPACE, DELETE_TRAIL_KEYSPACE,
};
use aruna_core::operation::Operation;
use aruna_core::stream::BackendStream;
use aruna_core::structs::checksum::{HASH_BLAKE3, HASH_MD5};
use aruna_core::structs::identity::realm::RealmId;
use aruna_core::structs::storage::backend_import::{BackendImport, DEFAULT_PATTERN};
use aruna_core::structs::storage::blob::{BackendRef, BlobCleanupWork, BlobVersion};
use aruna_core::structs::storage::format::{EncodingClass, StoredFormat, StoredLayout};
use aruna_core::structs::storage::overflow::{BucketLimits, OPEN_RETRY_MS, OpenFailure};
use aruna_core::structs::storage::proof::{proof_id, proof_key};
use aruna_core::structs::storage::routing::{
    BackendCatalog, GroupRoutingInputs, RoutingSnapshot, RoutingTarget,
};
use aruna_core::structs::storage::usage::BucketDelta;
use aruna_core::user::id::UserId;
use aruna_runner::testing::child_changes;
use std::collections::{BTreeSet, HashMap};
use std::time::SystemTime;

fn backend_id() -> Ulid {
    Ulid::from_bytes([5u8; 16])
}

fn rule(import_id: Ulid, bucket: &str, key_prefix: &str, pattern: &str) -> BackendImport {
    BackendImport {
        import_id,
        group_id: Ulid::from_parts(2, 2),
        backend_id: backend_id(),
        backend_prefix: "raw/".to_string(),
        bucket: bucket.to_string(),
        key_prefix: key_prefix.to_string(),
        schedule: None,
        created_by: UserId::default(),
        created_at: SystemTime::UNIX_EPOCH,
        updated_at: SystemTime::UNIX_EPOCH,
        last_job: None,
        last_started_ms: None,
        write_backend_id: None,
        write_prefix: None,
        write_pattern: pattern.to_string(),
    }
}

fn operation(pattern: &str) -> PutObjectOperation {
    let rule = rule(Ulid::from_bytes([4u8; 16]), "bucket", "in/", pattern);
    let catalog = BackendCatalog::new("default").with_backend("default", None);
    let routing = RoutingSnapshot::new(Ulid::from_parts(2, 2), catalog).with_group_inputs(
        GroupRoutingInputs {
            default_target: Some(RoutingTarget::Backend(BackendRef::Group(backend_id()))),
            backend_ids: BTreeSet::from([backend_id()]),
            imports: vec![rule],
            ..Default::default()
        },
    );
    let realm_id = RealmId::from_bytes([1u8; 32]);
    PutObjectOperation::new(PutObjectConfig {
        user_id: UserId::local(Ulid::from_parts(1, 1), realm_id),
        group_id: routing.group_id,
        realm_id,
        node_id: iroh::SecretKey::from_bytes(&[65; 32]).public(),
        request: PutObjectInput {
            bucket: "bucket".to_string(),
            key: "in/x/one.csv".to_string(),
            content_length: Some(3),
            body: Some(BackendStream::new(tokio_util::io::ReaderStream::new(
                &b"abc"[..],
            ))),
        },
        expected_checksums: Vec::new(),
        checksum_type: None,
        exists: false,
        version_source: None,
        preassigned_version_id: None,
        quota_ceiling: None,
        routing,
    })
}

fn row(value: Option<Vec<u8>>) -> IoResult {
    values(vec![value.map(Into::into)])
}

fn fenced(result: Result<Fenced, StorageError>) -> IoResult {
    IoResult::Child(ChildOutcome::new(result))
}

/// Runs the gate reads of a bucket without policies, fence or encryption.
fn begin(operation: &mut PutObjectOperation) -> Turn {
    operation.first().unwrap();
    operation.next(row(None)).unwrap();
    operation.next(row(None)).unwrap();
    operation.next(row(None))
}

/// Answers the stored intent and its sync; the write waits for both.
fn past_intent(operation: &mut PutObjectOperation) -> Turn {
    assert_eq!(operation.state, PutObjectState::WriteIntent);
    let turn = operation.next(fenced(Ok(Fenced::Written)));
    assert!(matches!(turn, Ok(Next::Call(IoCall::Sync))), "{turn:?}");
    operation.next(IoResult::Done)
}

fn written_at(path: String, ulid: Ulid) -> BackendLocation {
    BackendLocation {
        backend: BackendRef::Group(backend_id()),
        storage_class: None,
        root: String::new(),
        storage_bucket: String::new(),
        backend_path: path,
        ulid,
        format: StoredFormat::default(),
        created_by: UserId::default(),
        created_at: SystemTime::UNIX_EPOCH,
        staging: false,
        partial: false,
        blob_size: 3,
        hashes: HashMap::from([(HASH_BLAKE3.to_string(), vec![7u8; 32])]),
    }
}

fn plain_write(turn: &Turn) -> &PlainPath {
    match asked(turn).as_blob() {
        Some(BlobEffect::WritePlain { plain, .. }) => plain,
        other => panic!("expected a plain write, got {other:?}"),
    }
}

#[test]
fn mapped_needs_path() {
    let mapped = |key: &str| {
        let mut operation = operation("{dir}{name}");
        operation.config.routing.imports[0].key_prefix = String::new();
        operation.config.request.key = key.to_string();
        let turn = begin(&mut operation);
        (operation, turn)
    };
    let (mut operation, _) = mapped("data/a.csv");
    // The same-name write first looks at the exact key in the provider bucket.
    let turn = operation.next(row(None));
    let Some(BlobEffect::StatPlain { path, .. }) = asked(&turn).as_blob() else {
        panic!("expected a plain path, got {turn:?}")
    };
    assert_eq!(path, "raw/data/a.csv");
    // A folder key is written at its exact key, without looking first.
    let (mut operation, _) = mapped("reports/");
    let turn = past_intent(&mut operation);
    assert_eq!(plain_write(&turn).path, "raw/reports/");
    // Keys without a plain path are refused before any byte is written.
    for key in ["reports//a.csv", "reports//"] {
        let (_, turn) = mapped(key);
        assert_eq!(turn.err(), Some(PutObjectError::Unmapped), "{key}");
    }
}

/// The version transaction's records, after the scan of the rules that read the path
/// finds `readers`.
fn records(operation: &mut PutObjectOperation, readers: &[BackendImport]) -> Option<Turn> {
    let turn = operation.plain_records()?;
    let Ok(Next::Call(IoCall::Page { space, .. })) = &turn else {
        return Some(turn);
    };
    if *space != BACKEND_IMPORT_KEYSPACE {
        return Some(turn);
    }
    let rows = readers
        .iter()
        .map(|rule| (rule.key(), rule.to_bytes().unwrap().into()))
        .collect();
    Some(operation.next(IoResult::Page { rows, next: None }))
}

/// Another rule that reads the folder, created after the write was routed.
fn reader() -> BackendImport {
    rule(Ulid::from_parts(9, 9), "other", "", DEFAULT_PATTERN)
}

#[test]
fn keeps_shared_path() {
    // Another rule of the folder recorded the written path: the version is refused.
    let mut put = operation(DEFAULT_PATTERN);
    begin(&mut put).unwrap();
    let id = put.version_id.unwrap();
    // The rule that reads the folder is found in the version transaction.
    let other = reader().import_id;
    let path = format!("raw/x/one.csv~{id}");
    put.written_location = Some(written_at(path.clone(), id));
    put.output = Some(written_at(path.clone(), id));
    let turn = records(&mut put, &[reader()]).unwrap();
    let Ok(Next::Call(IoCall::Read(reads))) = &turn else {
        panic!("expected the fence read, got {turn:?}")
    };
    assert_eq!(reads[1].1, object_key(other, &path));
    let turn = put.import_rule_read(vec![Some(vec![1].into()), Some(vec![1].into())]);
    assert_eq!(
        turn.err(),
        Some(PutObjectError::BlobWriteFailed(BlobError::PathTaken))
    );
}

#[test]
fn orders_intent_acks() {
    // The write waits for the stored intent and then its sync, each answered once.
    let mut operation = operation(DEFAULT_PATTERN);
    begin(&mut operation).unwrap();
    let turn = operation.next(fenced(Ok(Fenced::Written)));
    assert!(matches!(turn, Ok(Next::Call(IoCall::Sync))));
    assert_eq!(operation.state, PutObjectState::SyncIntent);
    let turn = operation.next(IoResult::Done);
    plain_write(&turn);
    assert_eq!(operation.state, PutObjectState::WriteBlob);
}

#[test]
fn writes_unique_path() {
    let mut operation = operation(DEFAULT_PATTERN);
    let turn = begin(&mut operation);

    // The identity of the write is stored before any byte moves.
    assert!(matches!(turn, Ok(Next::Call(IoCall::Child(_)))));
    let id = operation.version_id.expect("the path names the version");
    let path = format!("raw/x/one.csv~{id}");
    assert_eq!(
        operation.written_intent,
        [intent_key(Ulid::from_bytes([4u8; 16]), &path, id)],
        "a unique path gets one intent"
    );
    let turn = past_intent(&mut operation);
    let plain = plain_write(&turn);
    assert_eq!(plain.path, path);
    assert_eq!(plain.ulid, id);
    assert!(!plain.if_not_exists);

    // A failed write leaves the tenant path alone.
    let written = BlobEvent::PlainWritten {
        location: written_at(plain.path.clone(), id),
        version: None,
        etag: None,
    };
    operation.next(event(Event::blob(written))).unwrap();
    operation.state = PutObjectState::Error;
    assert!(operation.abort().is_empty());
}

#[test]
fn guards_import_rows() {
    let guarded = |found: Option<Vec<u8>>| {
        let mut operation = operation(DEFAULT_PATTERN)
            .with_import_rows(Ulid::from_bytes([4u8; 16]), Vec::new())
            .with_import_guards(vec![(
                IMPORTED_OBJECT_KEYSPACE,
                Key::from(vec![1u8]),
                Some(Value::from(vec![2u8])),
            )]);
        let turn = records(&mut operation, &[]).expect("the guarded rule read");
        assert_eq!(read_spaces(&turn).len(), 2);
        let turn =
            operation.import_rule_read(vec![Some(Value::from(vec![0u8])), found.map(Value::from)]);
        (operation, turn)
    };
    // A row that changed since the import read it refuses the write.
    let (_, turn) = guarded(Some(vec![3u8]));
    assert_eq!(turn.err(), Some(PutObjectError::HeadChanged));
    let (_, turn) = guarded(None);
    assert_eq!(turn.err(), Some(PutObjectError::HeadChanged));
    let (kept, turn) = guarded(Some(vec![2u8]));
    assert_eq!(kept.rule_exists, Some(true));
    assert_ne!(turn.err(), Some(PutObjectError::HeadChanged));
}

#[test]
fn checks_delete_trail() {
    use aruna_core::structs::storage::delete_audit::{BlobAuditKind, BlobAuditRecord};
    let id = Ulid::from_parts(1_000, 1);
    let checked = |kind: BlobAuditKind, head: bool| {
        let mut operation = operation(DEFAULT_PATTERN)
            .with_import_rows(Ulid::from_bytes([4u8; 16]), Vec::new())
            .with_trail_check(id);
        operation.rule_exists = Some(true);
        if head {
            operation.existing_pointer = Some(CurrentVersionPointer::new(Ulid::nil()));
        }
        // The trail is read in the version transaction, so a later delete conflicts. The
        // bucket's creation row comes first and names the incarnation.
        let turn = records(&mut operation, &[]).expect("the trail read");
        assert_eq!(
            read_spaces(&turn),
            [aruna_core::keyspaces::BUCKET_CREATION_KEYSPACE]
        );
        let turn = operation.next(row(None));
        let Ok(Next::Call(IoCall::Page { space, .. })) = turn else {
            panic!("expected one trail page, got {turn:?}")
        };
        assert_eq!(space, DELETE_TRAIL_KEYSPACE);
        let record = BlobAuditRecord {
            realm_id: RealmId::from_bytes([1; 32]),
            group_id: operation.config.group_id,
            node_id: iroh::SecretKey::from_bytes(&[65; 32]).public(),
            user_id: Default::default(),
            kind,
            bucket: operation.config.request.bucket.clone(),
            key: operation.config.request.key.clone(),
            version_id: Some(Ulid::nil()),
            occurred_at_ms: 2_000,
        };
        let rows = vec![(
            Key::from(vec![1u8]),
            Value::from(record.to_bytes().unwrap()),
        )];
        let turn = operation.next(IoResult::Page { rows, next: None });
        // The purges of the group are the second range, read in the same transaction.
        let Ok(Next::Call(IoCall::Page { prefix, .. })) = turn else {
            panic!("expected the purge range, got {turn:?}")
        };
        let purges = aruna_core::structs::storage::delete_audit::purge_prefix;
        let group = operation.config.group_id;
        assert_eq!(prefix, Key::from(purges(group, "bucket", 0)));
        operation.next(IoResult::Page {
            rows: Vec::new(),
            next: None,
        })
    };
    let deleted = |turn: &Turn| matches!(turn, Err(PutObjectError::HistoryDeleted));
    // A key whose head was deleted on purpose gets no version back.
    assert!(deleted(&checked(BlobAuditKind::DeleteMarker, false)));
    // Below a current head older history may join.
    assert!(!deleted(&checked(BlobAuditKind::DeleteVersion, true)));
}

// A location id that comes to name other bytes, as after a rename, finds no earlier proof.
#[test]
fn proof_binds_bytes() {
    let written = written_at("raw/x/one.csv".to_string(), Ulid::from_parts(1, 1));
    let mut renamed = written.clone();
    renamed.hashes.insert(HASH_BLAKE3.to_string(), vec![8; 32]);
    assert_ne!(proof_id(&written), proof_id(&renamed));
}

// A re-import of the same file and bytes moves its proof to the older location; a proof of
// another file with the same bytes never moves.
#[test]
fn proof_follows_file() {
    let written = written_at("raw/x/one.csv".to_string(), Ulid::from_parts(1, 1));
    let key = proof_key(proof_id(&written), 3);
    let older = written_at("raw/x/one.csv".to_string(), Ulid::from_parts(3, 3));
    let moved = Some(proof_key(proof_id(&older), 3));
    assert_eq!(adopted_key(&key, &written, &older), moved);
    let other = written_at("raw/x/two.csv".to_string(), Ulid::from_parts(3, 3));
    assert_eq!(adopted_key(&key, &written, &other), None);
}

// An import of bytes another linked path holds keeps a location of its own, and its own proof.
#[test]
fn keeps_own_path() {
    let mut operation = operation(DEFAULT_PATTERN);
    operation.publishing = true;
    let archive = written_at("raw/x/archive.csv".to_string(), Ulid::from_parts(1, 1));
    (operation.adopted, operation.written_location) = (true, Some(archive.clone()));
    let current = written_at("raw/x/current.csv".to_string(), Ulid::from_parts(3, 3));
    let turn = operation.hash_checked(Some(Value::from(current.to_bytes().unwrap())));
    assert_eq!(read_spaces(&turn), [BLOB_LOCATIONS_KEYSPACE]);
    let layout = operation
        .written_location
        .map(|location| location.format.layout);
    assert_eq!(layout, Some(StoredLayout::Plain(archive.ulid)));
}

// A re-import of the file the expected head reads at its own location keeps that location.
#[test]
fn repeat_import_adopts() {
    let import = Ulid::from_parts(9, 9);
    let mut operation = operation(DEFAULT_PATTERN).with_import_rows(import, vec![]);
    operation.publishing = true;
    let archive = written_at("raw/x/archive.csv".to_string(), Ulid::from_parts(1, 1));
    (operation.adopted, operation.written_location) = (true, Some(archive));
    operation.expected_head = Some(Some(Ulid::from_parts(5, 5)));
    let current = written_at("raw/x/current.csv".to_string(), Ulid::from_parts(3, 3));
    let turn = operation.hash_checked(Some(Value::from(current.to_bytes().unwrap())));
    assert_eq!(read_spaces(&turn), [BLOB_VERSIONS_KEYSPACE]);
    let mut kept = written_at("raw/x/archive.csv".to_string(), Ulid::from_parts(4, 4));
    kept.format.layout = StoredLayout::Plain(kept.ulid);
    let (backend, encoding) = (kept.backend.clone(), kept.format.encoding());
    let (at, user) = (SystemTime::UNIX_EPOCH, UserId::default());
    let version = BlobVersion::materialized([7; 32], backend, encoding, at, user, None);
    for row in [version.to_bytes().unwrap(), kept.to_bytes().unwrap()] {
        operation.next(values(vec![Some(row.into())])).unwrap();
    }
    // Neither the import nor the kept file names a provider version, so they match.
    operation.next(values(vec![None])).unwrap();
    assert_eq!(operation.output, Some(kept.clone()));
    assert_eq!(operation.dedup, None);
    // The kept file pinned to another provider version is not adopted; the fresh lookup runs.
    (operation.state, operation.output) = (PutObjectState::ReadDedupProvider, Some(kept));
    let turn = operation.next(values(vec![Some(Value::from(b"v1".to_vec()))]));
    assert_eq!(read_spaces(&turn), [BLOB_LOCATIONS_KEYSPACE]);
    assert_eq!(operation.output, None);
}

#[test]
fn records_own_write() {
    let records = |rule: bool, deduplicated: bool| {
        let mut operation = operation("{dir}{name}");
        begin(&mut operation).unwrap();
        let id = operation.version_id.unwrap();
        let location = written_at("raw/x/one.csv".to_string(), id);
        operation.written_location = Some(location.clone());
        operation.output = Some(match deduplicated {
            // An identical earlier upload to the same name keeps its own location.
            true => written_at("raw/x/one.csv".to_string(), Ulid::from_parts(3, 3)),
            false => location,
        });
        let plain = operation.plain.as_mut().unwrap();
        (plain.version, plain.etag) = (Some("v1".to_string()), Some("\"e1\"".to_string()));

        // The import row needs the rule, read in the version transaction.
        let turn = records(&mut operation, &[]).expect("the rule read");
        assert_eq!(read_spaces(&turn), [BACKEND_IMPORT_KEYSPACE]);
        let turn = operation.next(row(rule.then(|| vec![0u8])));
        (id, written(&turn).to_vec())
    };

    let (id, writes) = records(true, false);
    let [
        (version_space, version_row, version),
        (row_space, row_key, row),
    ] = writes.as_slice()
    else {
        panic!("expected the backend version and the import row")
    };
    assert_eq!(*version_space, BACKEND_VERSION_KEYSPACE);
    assert_eq!(*version_row, version_key(id));
    assert_eq!(version.as_ref(), b"v1");
    assert_eq!(*row_space, IMPORTED_OBJECT_KEYSPACE);
    assert_eq!(
        *row_key,
        object_key(Ulid::from_bytes([4u8; 16]), "raw/x/one.csv")
    );
    let row = ImportedObject::from_bytes(row).unwrap();
    assert_eq!(row.key.as_deref(), Some("in/x/one.csv"));
    assert_eq!(row.version_id, id);
    // The backend's ETag lets the first listing compare without reading the file.
    assert_eq!(row.etag.as_deref(), Some("\"e1\""));
    assert!(!row.unlisted());

    // Without the rule only the backend version is written; the version still commits.
    let (_, writes) = records(false, false);
    assert_eq!(writes.len(), 1);
    assert_eq!(writes[0].0, BACKEND_VERSION_KEYSPACE);

    // A deduplicated version reads an older location; the written path still gets its row.
    let (_, writes) = records(true, true);
    let [(row_space, row_key, _)] = writes.as_slice() else {
        panic!("expected only the import row, got {writes:?}")
    };
    assert_eq!(*row_space, IMPORTED_OBJECT_KEYSPACE);
    assert_eq!(
        *row_key,
        object_key(Ulid::from_bytes([4u8; 16]), "raw/x/one.csv")
    );
}

#[test]
fn retires_own_intent() {
    let mut put = operation("{dir}{name}");
    begin(&mut put).unwrap();
    let id = put.version_id.unwrap();
    let location = written_at("raw/x/one.csv".to_string(), id);
    put.written_location = Some(location.clone());
    put.output = Some(location);
    let keys = intent_keys(Ulid::from_bytes([4u8; 16]), "raw/x/one.csv", id, true);
    put.written_intent = keys.clone();
    records(&mut put, &[]).unwrap().unwrap();
    put.next(row(Some(vec![0u8]))).unwrap();

    // The committed version makes its intent obsolete in the same transaction.
    let turn = put.next(IoResult::Done);
    let Ok(Next::Call(IoCall::Delete(deletes))) = turn else {
        panic!("expected the intent delete, got {turn:?}")
    };
    // Both paths the write could have taken lose their intent.
    let space = IMPORT_INTENT_KEYSPACE;
    let expected: Vec<_> = keys.into_iter().map(|key| (space, key)).collect();
    assert_eq!(deletes, expected);
    let turn = put.next(IoResult::Done);
    assert!(matches!(turn, Ok(Next::Then { .. })), "{turn:?}");
}

#[test]
fn fences_import_rows() {
    let import_id = Ulid::from_bytes([4u8; 16]);
    let row_written = (
        IMPORTED_OBJECT_KEYSPACE,
        Key::from(vec![1u8]),
        Value::from(vec![2u8]),
    );
    let fenced = |exists: bool| {
        let mut operation =
            operation(DEFAULT_PATTERN).with_import_rows(import_id, vec![row_written.clone()]);
        let turn = records(&mut operation, &[]).expect("a rule read");
        let Ok(Next::Call(IoCall::Read(reads))) = turn else {
            panic!("expected the rule read, got {turn:?}")
        };
        assert_eq!(reads[0].0, BACKEND_IMPORT_KEYSPACE);
        assert_eq!(reads[0].1, import_key(Ulid::from_parts(2, 2), import_id));
        operation.next(row(exists.then(|| vec![0u8])))
    };

    let turn = fenced(true);
    assert_eq!(written(&turn), std::slice::from_ref(&row_written));
    // A removed rule refuses the version, so no row outlives it.
    assert_eq!(fenced(false).err(), Some(PutObjectError::ImportRemoved));
}

#[test]
fn drops_deduplicated_version() {
    let version_written = (
        BACKEND_VERSION_KEYSPACE,
        version_key(Ulid::from_parts(5, 5)),
        Value::from(b"v1".to_vec()),
    );
    let file = written_at("raw/a.csv".to_string(), Ulid::from_parts(5, 5));
    let key = proof_key(proof_id(&file), 0);
    let proof = (FILE_PROOF_KEYSPACE, key, Value::from(vec![1u8]));
    let rows = |committed: Ulid| {
        let import_id = Ulid::from_bytes([4u8; 16]);
        let staged = vec![version_written.clone(), proof.clone()];
        let mut operation = operation(DEFAULT_PATTERN).with_import_rows(import_id, staged);
        operation.written_location = Some(file.clone());
        operation.output = Some(written_at("raw/a.csv".to_string(), committed));
        records(&mut operation, &[]).expect("a rule read").unwrap();
        operation.next(row(Some(vec![0u8])))
    };

    // A kept provider version pins reads; the proof beside it is dropped.
    let turn = rows(Ulid::from_parts(5, 5));
    assert_eq!(written(&turn), std::slice::from_ref(&version_written));
    // Dedup keeps an older location, so the new one gets no version row; the older one takes
    // the fresh proof, which replaces whatever it held before.
    let turn = rows(Ulid::from_parts(6, 6));
    let mut versions = written(&turn).iter();
    assert!(versions.all(|(space, ..)| *space != BACKEND_VERSION_KEYSPACE));
    let older = written_at("raw/a.csv".to_string(), Ulid::from_parts(6, 6));
    let key = proof_key(proof_id(&older), 0);
    let moved = (FILE_PROOF_KEYSPACE, key, proof.2.clone());
    assert!(written(&turn).contains(&moved));
}

#[test]
fn checks_expected_head() {
    let head = Ulid::from_parts(9, 9);
    let pointer = |id| {
        Some(
            CurrentVersionPointer::new_with_generation(id, 1)
                .to_bytes()
                .unwrap(),
        )
    };
    let lookup = |expected: Option<Ulid>, found: Option<Vec<u8>>| {
        let mut operation = operation(DEFAULT_PATTERN).with_expected_head(expected);
        operation.output = Some(written_at("raw/a.csv".to_string(), Ulid::from_parts(5, 5)));
        operation.state = PutObjectState::ReadObjectLookup;
        operation.next(IoResult::Values(vec![found.map(Into::into), None]))
    };

    assert_eq!(
        read_spaces(&lookup(Some(head), pointer(head))),
        [BLOB_VERSIONS_KEYSPACE]
    );
    assert!(matches!(
        lookup(None, None),
        Ok(Next::Call(IoCall::Write(_)))
    ));

    // A write or a delete marker since the caller looked keeps the key.
    for (expected, found) in [
        (Some(head), pointer(Ulid::from_parts(9, 10))),
        (None, pointer(head)),
        (Some(head), None),
    ] {
        let turn = lookup(expected, found);
        assert_eq!(turn.err(), Some(PutObjectError::HeadChanged));
    }
}

#[test]
fn picks_same_name() {
    let id = Ulid::from_parts(7, 7);
    let path = "raw/a.csv";
    assert_eq!(
        same_name_path(path, id, false, false),
        (path.to_string(), true)
    );
    assert_eq!(
        same_name_path(path, id, false, true),
        (path.to_string(), true)
    );
    // A backend with versions keeps the replaced bytes, so the write overwrites.
    assert_eq!(
        same_name_path(path, id, true, true),
        (path.to_string(), false)
    );
    // Without versions the write goes next to the file, never over it.
    assert_eq!(
        same_name_path(path, id, true, false),
        (format!("raw/a.csv~{id}"), true)
    );
}

/// Runs the gates and the read of the rule's record at the path, answered with `row`.
fn owner_answered(operation: &mut PutObjectOperation, owner: Option<&str>) -> Turn {
    let turn = begin(operation);
    assert_eq!(read_spaces(&turn), [IMPORTED_OBJECT_KEYSPACE]);
    let owner = owner.map(|key| {
        let id = Ulid::from_parts(8, 8);
        ImportedObject::written(id, key.to_string(), 3, None)
            .to_bytes()
            .unwrap()
    });
    operation.next(row(owner))
}

fn stat(exists: bool, version: Option<&str>) -> IoResult {
    let version = version.map(str::to_string);
    event(Event::blob(BlobEvent::PlainStat { exists, version }))
}

#[test]
fn ignores_keyless_rows() {
    // An imported `raw/a.csv` maps to `in/a.csv`, yet `in/x/a.csv` can give the same path.
    let listed = aruna_core::structs::storage::backend_import::ExternalObject {
        key: "raw/a.csv".to_string(),
        size: 3,
        etag: None,
        modified_ms: None,
    };
    let row = ImportedObject::new(Ulid::from_parts(8, 8), &listed);
    assert_eq!(row.key, None);
    let row = row.to_bytes().unwrap();
    assert_eq!(path_owned(Some(&row), "in/x/a.csv"), Ok(false));
}

#[test]
fn keeps_foreign_files() {
    // Only the file the rule recorded for this key is replaced on a backend with versions.
    let cases = [
        (Some("in/x/one.csv"), false),
        (Some("other/one.csv"), true),
        (None, true),
    ];
    for (owner, tagged) in cases {
        let mut operation = operation("{dir}{name}");
        owner_answered(&mut operation, owner).unwrap();
        let id = operation.version_id.unwrap();
        operation.next(stat(true, Some("v1"))).unwrap();
        let turn = past_intent(&mut operation);
        let plain = plain_write(&turn);
        let expected = match tagged {
            true => (format!("raw/x/one.csv~{id}"), true),
            false => ("raw/x/one.csv".to_string(), false),
        };
        assert_eq!(
            (plain.path.clone(), plain.if_not_exists),
            expected,
            "{owner:?}"
        );
    }
}

#[test]
fn stats_same_name() {
    let mut operation = operation("{dir}{name}");
    let turn = owner_answered(&mut operation, None);
    let id = operation.version_id.unwrap();
    assert!(
        matches!((asked(&turn)).as_blob(), Some(BlobEffect::StatPlain { path, .. }) if path == "raw/x/one.csv")
    );

    operation.next(stat(true, None)).unwrap();
    let turn = past_intent(&mut operation);
    let plain = plain_write(&turn);
    assert_eq!(plain.path, format!("raw/x/one.csv~{id}"));
    assert!(plain.if_not_exists);
}

#[test]
fn guards_plain_create() {
    // An occupied exact path on a versioned backend is refused before any backend write.
    let mut occupied = operation("{dir}{name}").create_only();
    let turn = begin(&mut occupied);
    assert_eq!(read_spaces(&turn), [BLOB_HEAD_KEYSPACE]);
    let turn = occupied.next(row(None));
    assert_eq!(read_spaces(&turn), [IMPORTED_OBJECT_KEYSPACE]);
    let owner =
        ImportedObject::written(Ulid::from_parts(8, 8), "in/x/one.csv".to_string(), 3, None)
            .to_bytes()
            .unwrap();
    occupied.next(row(Some(owner))).unwrap();
    assert_eq!(
        occupied.next(stat(true, Some("v1"))).err(),
        Some(PutObjectError::ObjectExists)
    );

    // A free exact path uses if_not_exists + exact so concurrent creation fails as ObjectExists.
    let mut free = operation("{dir}{name}").create_only();
    begin(&mut free).unwrap();
    free.next(row(None)).unwrap();
    free.next(row(None)).unwrap();
    free.next(stat(false, None)).unwrap();
    let turn = past_intent(&mut free);
    let plain = plain_write(&turn);
    assert_eq!(plain.path, "raw/x/one.csv");
    assert!(plain.if_not_exists);
    assert!(plain.exact);
}

#[test]
fn recognizes_imported_create() {
    // When a concurrent import registered this create_only write's own version between
    // physical write and publication, publication recognizes its own verified bytes instead
    // of returning a false HTTP 412 ObjectExists.
    let mut own = operation("{dir}{name}").create_only();
    begin(&mut own).unwrap();
    let id = own.version_id.unwrap();
    let loc = written_at("raw/x/one.csv".to_string(), id);
    own.written_location = Some(loc.clone());
    own.output = Some(loc);
    own.new_blob = true;
    own.existing_pointer = Some(CurrentVersionPointer::new(id));
    let stored = BlobVersion::materialized(
        [7u8; 32],
        BackendRef::Group(backend_id()),
        EncodingClass::Raw,
        SystemTime::UNIX_EPOCH,
        UserId::default(),
        None,
    )
    .to_bytes()
    .unwrap();
    // Liveness sees the live head, defers create_only refusal for listed writes to ReadHistory.
    let turn = own.liveness_read(Some(Value::from(stored.clone())));
    assert_eq!(read_spaces(&turn), [BLOB_VERSIONS_KEYSPACE]);
    let turn = own.next(row(Some(stored.clone())));
    assert!(matches!(turn, Ok(Next::Then { .. })), "{turn:?}");

    // A competing live head whose version differs from our own still fails with ObjectExists.
    let mut competing = operation("{dir}{name}").create_only();
    begin(&mut competing).unwrap();
    let id = competing.version_id.unwrap();
    let loc = written_at("raw/x/one.csv".to_string(), id);
    competing.written_location = Some(loc.clone());
    competing.output = Some(loc);
    competing.new_blob = true;
    competing.existing_pointer = Some(CurrentVersionPointer::new(Ulid::from_parts(99, 99)));
    let turn = competing.liveness_read(Some(Value::from(stored)));
    assert_eq!(read_spaces(&turn), [BLOB_VERSIONS_KEYSPACE]);
    assert_eq!(
        competing.next(row(None)).err(),
        Some(PutObjectError::ObjectExists)
    );
}

#[test]
fn enforces_put_match() {
    // Pre-plain If-Match rejects an absent head before touching the backend.
    let mut missing =
        operation("{dir}{name}").with_if_match(DeleteIfMatch::Strong("deadbeef".into()));
    let turn = begin(&mut missing);
    assert_eq!(read_spaces(&turn), [BLOB_HEAD_KEYSPACE]);
    assert_eq!(
        missing.next(row(None)).err(),
        Some(PutObjectError::PreconditionFailed)
    );

    // In-transaction If-Match rejects mismatched MD5 and accepts matching MD5.
    let mut loc = written_at("raw/x/one.csv".to_string(), Ulid::from_parts(5, 5));
    loc.hashes
        .insert(HASH_MD5.to_string(), vec![0xaa, 0xbb, 0xcc]);
    let version = BlobVersion::materialized(
        [7u8; 32],
        BackendRef::Group(backend_id()),
        EncodingClass::Raw,
        SystemTime::UNIX_EPOCH,
        UserId::default(),
        None,
    )
    .to_bytes()
    .unwrap();

    let mut bad = operation("{dir}{name}").with_if_match(DeleteIfMatch::Strong("112233".into()));
    begin(&mut bad).unwrap();
    let id = bad.version_id.unwrap();
    bad.output = Some(written_at("raw/x/one.csv".to_string(), id));
    bad.existing_pointer = Some(CurrentVersionPointer::new(Ulid::from_parts(5, 5)));
    let turn = bad.liveness_read(Some(Value::from(version.clone())));
    assert_eq!(read_spaces(&turn), [BLOB_LOCATIONS_KEYSPACE]);
    let turn = bad.next(row(Some(loc.to_bytes().unwrap())));
    assert_eq!(read_spaces(&turn), [BLOB_VERSIONS_KEYSPACE]);
    assert_eq!(
        bad.next(row(None)).err(),
        Some(PutObjectError::PreconditionFailed)
    );

    let mut good = operation("{dir}{name}").with_if_match(DeleteIfMatch::Strong("aabbcc".into()));
    begin(&mut good).unwrap();
    let id = good.version_id.unwrap();
    good.output = Some(written_at("raw/x/one.csv".to_string(), id));
    good.existing_pointer = Some(CurrentVersionPointer::new(Ulid::from_parts(5, 5)));
    let turn = good.liveness_read(Some(Value::from(version)));
    assert_eq!(read_spaces(&turn), [BLOB_LOCATIONS_KEYSPACE]);
    let turn = good.next(row(Some(loc.to_bytes().unwrap())));
    assert_eq!(read_spaces(&turn), [BLOB_VERSIONS_KEYSPACE]);
    let turn = good.next(row(None));
    assert!(matches!(turn, Ok(Next::Call(IoCall::Read(_)))));
}

#[test]
fn adopts_registered_version() {
    let found = |stored: Option<[u8; 32]>| {
        let mut put = operation("{dir}{name}");
        begin(&mut put).unwrap();
        let id = put.version_id.unwrap();
        put.output = Some(written_at("raw/x/one.csv".to_string(), id));
        put.new_blob = true;
        // The version is read in the transaction before the head moves.
        let turn = put.write_current_lookup(None);
        assert_eq!(read_spaces(&turn), [BLOB_VERSIONS_KEYSPACE]);
        let version = stored.map(|hash| {
            let version = BlobVersion::materialized(
                hash,
                BackendRef::Group(backend_id()),
                EncodingClass::Raw,
                SystemTime::UNIX_EPOCH,
                UserId::default(),
                None,
            );
            version.to_bytes().unwrap()
        });
        let turn = put.next(row(version));
        (put, turn)
    };
    // Nothing registered yet: the delete trail is read, then the head moves as usual.
    let (mut put, _) = found(None);
    let turn = put.next(row(None));
    assert!(matches!(
        turn,
        Ok(Next::Call(IoCall::Page { space, .. })) if space == DELETE_TRAIL_KEYSPACE
    ));
    let page = || IoResult::Page {
        rows: Vec::new(),
        next: None,
    };
    put.next(page()).unwrap();
    let turn = put.next(page());
    assert_eq!(written(&turn)[1].0, BLOB_HEAD_KEYSPACE);
    // An import registered the same bytes first: no head move and no second charge.
    let (_, turn) = found(Some([7u8; 32]));
    assert!(matches!(turn, Ok(Next::Then { .. })), "{turn:?}");
    // Other bytes under the same version id are a conflict.
    let (_, turn) = found(Some([8u8; 32]));
    assert_eq!(turn.err(), Some(PutObjectError::VersionExists));
}

#[test]
fn records_written_hash() {
    let mut operation = operation("{dir}{name}");
    owner_answered(&mut operation, None).unwrap();
    operation.next(stat(false, None)).unwrap();
    past_intent(&mut operation).unwrap();
    // A backend without conditional writes put the bytes at the tagged path instead.
    let id = operation.version_id.unwrap();
    let tagged = format!("raw/x/one.csv~{id}");
    let written = BlobEvent::PlainWritten {
        location: written_at(tagged.clone(), id),
        version: None,
        etag: None,
    };
    let turn = operation.next(event(Event::blob(written)));
    // The hash is stored with a read of the rule before the version transaction starts.
    assert!(matches!(turn, Ok(Next::Call(IoCall::Child(_)))));
    assert_eq!(operation.state, PutObjectState::WriteEvidence);
    let turn = operation.next(fenced(Ok(Fenced::Written)));
    assert!(matches!(turn, Ok(Next::Call(IoCall::Child(_)))));
    assert_eq!(operation.state, PutObjectState::Publish);
}

#[test]
fn ahead_intent_refused() {
    // Bytes written ahead may still lose their version, so no import takes their file over.
    for ahead in [false, true] {
        let mut operation = operation(DEFAULT_PATTERN);
        begin(&mut operation).unwrap();
        past_intent(&mut operation).unwrap();
        let id = operation.version_id.unwrap();
        let path = format!("raw/x/one.csv~{id}");
        let written = event(Event::blob(BlobEvent::PlainWritten {
            location: written_at(path.clone(), id),
            version: None,
            etag: None,
        }));
        let mut ids = IdMint::new(1);
        let turn = match ahead {
            true => operation.write_ahead(Some(written), (1, &mut ids)),
            false => match operation.next(written) {
                Ok(Next::Call(call)) => Ok(Some(call)),
                other => panic!("expected the stored hash, got {other:?}"),
            },
        };
        let mut intent = operation.plain_intent().unwrap();
        (intent.written, intent.refused) = (Some([7; 32]), ahead);
        let key = intent_key(Ulid::from_bytes([4u8; 16]), &path, id);
        let rows = intent_rows(&[key], &intent).unwrap();
        let fence = FencedWrite::new(operation.rule_fence().unwrap(), rows);
        assert_eq!(turn, Ok(Some(IoCall::child(fence))), "ahead {ahead}");
    }
}

#[test]
fn stores_with_rule() {
    // A removed rule gets no intent: the fenced write stores nothing and fails the write.
    let mut operation = operation(DEFAULT_PATTERN);
    begin(&mut operation).unwrap();
    let turn = operation.next(fenced(Ok(Fenced::RuleGone)));
    assert!(operation.written_intent.is_empty());
    assert_eq!(turn.err(), Some(PutObjectError::ImportRemoved));
}

#[test]
fn taken_path_fails() {
    let mut operation = operation("{dir}{name}");
    owner_answered(&mut operation, None).unwrap();
    operation.next(stat(false, None)).unwrap();
    past_intent(&mut operation).unwrap();

    // Another upload took the free path first; nothing at the path is deleted.
    let taken = Event::blob(BlobEvent::Error(BlobError::PathTaken));
    let turn = operation.next(event(taken));
    // The refused write moved no byte, so its intent goes first, in a transaction of its own.
    let id = operation.version_id.unwrap();
    let Ok(Next::Call(call)) = turn else {
        panic!("expected the intent delete, got {turn:?}")
    };
    let deletes = child_changes(call, |_| None).deletes;
    // A free path may go to its tagged path on a backend without conditional writes.
    let keys = intent_keys(Ulid::from_bytes([4u8; 16]), "raw/x/one.csv", id, true);
    assert_eq!(keys.len(), 2);
    let found: Vec<_> = deletes.iter().map(|(_, key)| key.clone()).collect();
    assert_eq!(found, keys);
    // The write fails as taken only once the delete is on disk.
    let turn = operation.next(IoResult::Child(ChildOutcome::new(Ok::<_, IoError>(true))));
    assert!(matches!(turn, Ok(Next::Call(IoCall::Sync))));
    let turn = operation.next(IoResult::Done);
    assert_eq!(
        turn.err(),
        Some(PutObjectError::BlobWriteFailed(BlobError::PathTaken))
    );
    // The tenant path is never rolled back.
    operation.state = PutObjectState::Error;
    assert!(operation.abort().is_empty());
}

/// A write whose provider version is known, at its tagged path, before its transaction.
fn rewritten(hash: u8) -> PutObjectOperation {
    let mut operation = operation(DEFAULT_PATTERN);
    (operation.version_id, operation.publishing) = (Some(Ulid::from_parts(9, 1)), true);
    let resolved = ResolvedBackend::new(BackendRef::Group(backend_id()), None);
    let target = operation.plain_places(&resolved).remove(0);
    operation.plain = Some(PlainWrite {
        target,
        places: Vec::new(),
        resolved,
        version: Some("v2".to_string()),
        etag: None,
        owned: true,
        recorded: None,
        counts: None,
    });
    let mut new = written_at("raw/x/one.csv~new".to_string(), Ulid::from_parts(5, 5));
    new.hashes.insert(HASH_BLAKE3.to_string(), vec![hash; 32]);
    operation.written_location = Some(new);
    operation
}

/// Answers the reads of the current version, whose file holds bytes with hash 7.
fn current(operation: &mut PutObjectOperation, old: &BackendLocation) -> Turn {
    // The probe before publication found the older file.
    operation.stored_copy = Some(old.clone());
    let turn = operation.read_current().unwrap();
    assert_eq!(read_spaces(&turn), [BLOB_HEAD_KEYSPACE]);
    let head = CurrentVersionPointer::new(Ulid::from_parts(8, 1));
    operation.next(row(Some(head.to_bytes().unwrap()))).unwrap();
    let version = BlobVersion::materialized(
        [7; 32],
        BackendRef::Group(backend_id()),
        old.format.encoding(),
        SystemTime::UNIX_EPOCH,
        UserId::default(),
        None,
    );
    operation.next(row(Some(version.to_bytes().unwrap())))
}

#[test]
fn reuses_same_file() {
    let mut old = written_at("raw/x/one.csv~old".to_string(), Ulid::from_parts(4, 4));
    old.format.layout = StoredLayout::Plain(old.ulid);
    let mut operation = rewritten(7);
    let turn = current(&mut operation, &old);
    assert_eq!(read_spaces(&turn), [BLOB_LOCATIONS_KEYSPACE]);
    operation.next(row(Some(old.to_bytes().unwrap()))).unwrap();
    operation.next(row(Some(b"v1".to_vec()))).unwrap();
    // The older file's version is not being deleted, so it takes the new version.
    assert_eq!(operation.state, PutObjectState::ReadDedupClaim);
    operation.next(row(None)).unwrap();
    // The version reads the older file; the written one is released after the commit.
    assert_eq!(operation.output, Some(old.clone()));
    let (space, _, value) = operation
        .dedup_release(Ulid::from_bytes([9; 16]))
        .unwrap()
        .unwrap();
    assert_eq!(space, BLOB_CLEANUP_KEYSPACE);
    let work = BlobCleanupWork::from_bytes(&value).unwrap();
    let BlobCleanupWork::ReleaseRenamed {
        location,
        import_id,
        version_id,
        version,
    } = work
    else {
        panic!("expected a release, got {work:?}")
    };
    assert_eq!(location.backend_path, "raw/x/one.csv~new");
    assert_eq!(
        (import_id, version_id, version.as_str()),
        (Ulid::from_bytes([4u8; 16]), Ulid::from_parts(9, 1), "v2")
    );
}

#[test]
fn unconfirmed_file_kept() {
    // Before publication the older file is asked for at the backend; a transaction that has no
    // confirmed file keeps the written one and releases nothing.
    let mut old = written_at("raw/x/one.csv~old".to_string(), Ulid::from_parts(4, 4));
    old.format.layout = StoredLayout::Plain(old.ulid);
    let mut parent = rewritten(7);
    parent.publishing = false;
    current(&mut parent, &old).unwrap();
    let turn = parent.next(row(Some(old.to_bytes().unwrap())));
    let stat = asked(&turn).as_blob();
    assert!(matches!(stat, Some(BlobEffect::StatCopy { location }) if *location == old));
    let mut operation = rewritten(7);
    current(&mut operation, &old).unwrap();
    operation.stored_copy = None;
    let turn = operation.next(row(Some(old.to_bytes().unwrap())));
    assert_eq!(read_spaces(&turn), [BLOB_LOCATIONS_KEYSPACE]);
    assert!(operation.dedup_release(Ulid::from_bytes([9; 16])).is_none());
}

#[test]
fn keeps_other_bytes() {
    let mut old = written_at("raw/x/one.csv~old".to_string(), Ulid::from_parts(4, 4));
    old.format.layout = StoredLayout::Plain(old.ulid);
    // Other bytes than the current version's go the usual way and release nothing.
    let mut operation = rewritten(8);
    let turn = current(&mut operation, &old);
    assert_eq!(operation.state, PutObjectState::CheckHashLookup, "{turn:?}");
    assert!(operation.dedup_release(Ulid::from_bytes([9; 16])).is_none());
    // Without a backend version the written file cannot go, so it is kept as well.
    let mut operation = rewritten(7);
    if let Some(plain) = operation.plain.as_mut() {
        plain.version = None;
    }
    operation.start_hash_lookup().unwrap();
    assert_eq!(operation.state, PutObjectState::CheckHashLookup);
}

#[test]
fn reuses_older_version() {
    // A same-name re-upload on a versioned storage gives way to the older backend version.
    let reuse = |stored: &[u8]| {
        let mut old = written_at("raw/x/one.csv~new".to_string(), Ulid::from_parts(4, 4));
        old.format.layout = StoredLayout::Plain(old.ulid);
        let mut operation = rewritten(7);
        current(&mut operation, &old).unwrap();
        let turn = operation.next(row(Some(old.to_bytes().unwrap())));
        assert_eq!(read_spaces(&turn), [BACKEND_VERSION_KEYSPACE]);
        operation.next(row(Some(stored.to_vec()))).unwrap();
        if operation.state == PutObjectState::ReadDedupClaim {
            operation.next(row(None)).unwrap();
        }
        (operation, old)
    };
    let (operation, old) = reuse(b"v1");
    assert_eq!(operation.output, Some(old));
    assert!(operation.dedup_release(Ulid::from_bytes([9; 16])).is_some());
    // The same backend version is the same file; nothing is released.
    let (operation, _) = reuse(b"v2");
    assert_eq!(operation.state, PutObjectState::CheckHashLookup);
    assert!(operation.dedup_release(Ulid::from_bytes([9; 16])).is_none());
}

#[test]
fn skips_claimed_file() {
    // A backend version a release is deleting takes no new reader.
    let mut old = written_at("raw/x/one.csv~old".to_string(), Ulid::from_parts(4, 4));
    old.format.layout = StoredLayout::Plain(old.ulid);
    let mut operation = rewritten(7);
    current(&mut operation, &old).unwrap();
    operation.next(row(Some(old.to_bytes().unwrap()))).unwrap();
    operation.next(row(Some(b"v1".to_vec()))).unwrap();
    operation.next(row(Some(Vec::new()))).unwrap();
    assert_eq!(operation.state, PutObjectState::CheckHashLookup);
    assert!(operation.dedup_release(Ulid::from_bytes([9; 16])).is_none());
}

#[test]
fn marks_refused_intent() {
    let mut operation = operation(DEFAULT_PATTERN).with_if_match(
        aruna_core::structs::storage::backend_import::ObjectIfMatch::Strong("e1".to_string()),
    );
    let id = Ulid::from_parts(9, 1);
    operation.version_id = Some(id);
    let resolved = ResolvedBackend::new(BackendRef::Group(backend_id()), None);
    let target = operation.plain_places(&resolved).remove(0);
    let path = target.path.clone();
    operation.plain = Some(PlainWrite {
        target,
        places: Vec::new(),
        resolved,
        version: None,
        etag: None,
        owned: false,
        recorded: None,
        counts: None,
    });
    let intent = operation.plain_intent().unwrap();
    assert_eq!(
        intent.condition,
        WritePrecondition {
            create_only: false,
            if_match: Some(
                aruna_core::structs::storage::backend_import::ObjectIfMatch::Strong(
                    "e1".to_string()
                )
            ),
        }
    );
    assert!(!intent.refused);

    let mut written = written_at(path.clone(), id);
    written
        .hashes
        .insert(HASH_BLAKE3.to_string(), vec![7u8; 32]);
    operation.written_location = Some(written);
    operation.written_intent = vec![intent_key(Ulid::from_bytes([4u8; 16]), &path, id)];
    operation.state = PutObjectState::Publish;

    let refused = IoResult::Child(ChildOutcome::new(Err::<PutObjectResult, PutObjectError>(
        PutObjectError::PreconditionFailed,
    )));
    let turn = operation.next(refused);
    assert!(matches!(turn, Ok(Next::Call(IoCall::Child(_)))));
    assert_eq!(operation.state, PutObjectState::MarkRefusedIntent);

    let turn = operation.next(fenced(Ok(Fenced::Written)));
    assert!(matches!(turn, Ok(Next::Call(IoCall::Sync))));
    assert_eq!(operation.state, PutObjectState::SyncRefusedIntent);

    let turn = operation.next(IoResult::Done);
    assert_eq!(turn.err(), Some(PutObjectError::PreconditionFailed));

    // Else the file of a full group would appear once the group has room again.
    operation.state = PutObjectState::Publish;
    let full = PutObjectError::QuotaExceeded { limit: 1, usage: 2 };
    let refused = ChildOutcome::new(Err::<PutObjectResult, PutObjectError>(full));
    let turn = operation.next(IoResult::Child(refused));
    assert!(matches!(turn, Ok(Next::Call(IoCall::Child(_)))), "{turn:?}");
    assert_eq!(operation.state, PutObjectState::MarkRefusedIntent);
}

/// The rules of the provider buckets `lab` and `lab-2`; the second one takes new files.
const OLDER: Ulid = Ulid::from_parts(4, 4);
const OPEN: Ulid = Ulid::from_parts(6, 6);
const NOW: u64 = 1_000_000;

const TEN_FILES: BucketLimits = BucketLimits {
    max_objects: Some(10),
    max_bytes: None,
};

/// A write of `key` to a bucket with two provider buckets.
fn overflowed(key: &str, limits: Option<BucketLimits>) -> PutObjectOperation {
    let link = |import_id: Ulid, folder: &str| BackendImport {
        backend_prefix: folder.to_string(),
        ..rule(import_id, "bucket", "", "{dir}{name}")
    };
    let mut operation = operation("{dir}{name}");
    operation.config.request.key = key.to_string();
    let overflow = BucketOverflow {
        limits,
        open: OPEN,
        failure: None,
    };
    let routing = &mut operation.config.routing;
    routing.imports = vec![link(OLDER, "lab/"), link(OPEN, "lab-2/")];
    routing.overflows.insert("bucket".to_string(), overflow);
    operation
}

/// The record of a file of five bytes.
fn recorded_for(key: &str) -> Option<Value> {
    let row = ImportedObject::written(Ulid::from_parts(8, 8), key.to_string(), 5, None);
    Some(row.to_bytes().unwrap().into())
}

fn counted(objects: u64, logical_bytes: u64) -> Option<Value> {
    let counts = BucketCounters {
        objects,
        logical_bytes,
        ..Default::default()
    };
    Some(counts.to_bytes().unwrap().into())
}

fn stat_path(turn: &Turn) -> &str {
    match asked(turn).as_blob() {
        Some(BlobEffect::StatPlain { path, .. }) => path,
        other => panic!("expected the path stat, got {other:?}"),
    }
}

/// Runs the version transaction of a write whose three bytes reached `path`, with a rule that
/// keeps a record of it or not; returns what it counted and the calls after its commit.
fn committed(put: &mut PutObjectOperation, path: &str) -> (Vec<(Key, BucketDelta)>, Vec<IoCall>) {
    let id = *put.version_id.get_or_insert(Ulid::from_parts(9, 9));
    let location = written_at(path.to_string(), id);
    put.written_location = Some(location.clone());
    let mut child = put.publish_child();
    child.output = Some(location);
    child.stamp(NOW);
    let mut counts = Vec::new();
    let mut turn = child.charge_usage();
    loop {
        let answer = match &turn {
            Ok(Next::Call(IoCall::AddUsage { space, buckets, .. })) => {
                if *space == IMPORT_COUNT_KEYSPACE {
                    counts.extend(buckets.iter().cloned());
                }
                IoResult::Done
            }
            Ok(Next::Call(IoCall::Read(reads))) => {
                let found = |space: &str| space == BACKEND_IMPORT_KEYSPACE;
                let rows = reads.iter();
                let rows = rows.map(|(space, _)| found(space).then(|| Value::from(vec![1u8])));
                values(rows.collect())
            }
            Ok(Next::Call(IoCall::Page { .. })) => IoResult::Page {
                rows: Vec::new(),
                next: None,
            },
            Ok(Next::Call(IoCall::Write(_) | IoCall::Delete(_))) => IoResult::Done,
            _ => break,
        };
        turn = child.next(answer);
    }
    match turn {
        Ok(Next::Then { calls, .. }) => (counts, calls),
        other => panic!("expected the committed version, got {other:?}"),
    }
}

/// What a write of three bytes counts: a new file, or one that replaces the recorded five bytes.
fn added(import_id: Ulid, new: bool) -> (Key, BucketDelta) {
    let delta = BucketDelta {
        objects: i128::from(new),
        logical_bytes: if new { 3 } else { -2 },
        ..Default::default()
    };
    (count_key(import_id), delta)
}

fn wakes(calls: &[IoCall]) -> bool {
    calls.contains(&IoCall::task(TaskEffect::ShortenTimer {
        key: TaskKey::RunBackendImports,
        after: Duration::ZERO,
    }))
}

#[test]
fn new_key_opens() {
    // One read tells where the key is and what the open provider bucket counts.
    let mut put = overflowed("x/a.csv", Some(TEN_FILES));
    let turn = begin(&mut put);
    let Ok(Next::Call(IoCall::Read(reads))) = &turn else {
        panic!("expected the records of the paths, got {turn:?}")
    };
    let expected = [
        (IMPORTED_OBJECT_KEYSPACE, object_key(OPEN, "lab-2/x/a.csv")),
        (IMPORTED_OBJECT_KEYSPACE, object_key(OLDER, "lab/x/a.csv")),
        (IMPORT_COUNT_KEYSPACE, count_key(OPEN)),
    ];
    assert_eq!(*reads, expected);

    // No provider bucket holds the key, so it goes to the open one.
    let turn = put.next(values(vec![None, None, None]));
    assert_eq!(stat_path(&turn), "lab-2/x/a.csv");
    put.next(stat(false, None)).unwrap();
    let turn = past_intent(&mut put);
    assert_eq!(plain_write(&turn).path, "lab-2/x/a.csv");
    let id = put.version_id.unwrap();
    let intents = intent_keys(OPEN, "lab-2/x/a.csv", id, true);
    assert_eq!(put.written_intent, intents);
    // A transaction that runs again after a lost conflict counts the file once as well.
    for _ in 0..2 {
        let (counts, _) = committed(&mut put, "lab-2/x/a.csv");
        assert_eq!(counts, [added(OPEN, true)]);
    }

    // An answer that does not fit the read is refused.
    let mut put = overflowed("x/a.csv", Some(TEN_FILES));
    begin(&mut put).unwrap();
    let turn = put.next(values(vec![None, None]));
    assert_eq!(turn.err(), Some(PutObjectError::InvalidOperationState));
}

#[test]
fn overwrite_keeps_bucket() {
    // The older provider bucket holds the key, so the write replaces the file there.
    let mut put = overflowed("a.csv", Some(TEN_FILES));
    begin(&mut put).unwrap();
    let records = vec![None, recorded_for("a.csv"), counted(9, 0)];
    let turn = put.next(values(records));
    assert_eq!(stat_path(&turn), "lab/a.csv");
    put.next(stat(true, Some("v1"))).unwrap();
    let turn = past_intent(&mut put);
    let plain = plain_write(&turn);
    assert_eq!(plain.path, "lab/a.csv");
    assert!(!plain.if_not_exists);
    let id = put.version_id.unwrap();
    let intents = intent_keys(OLDER, "lab/a.csv", id, false);
    assert_eq!(put.written_intent, intents);
    // It counts only the bytes it changes, and for the older one, so the open one is not full.
    let (counts, calls) = committed(&mut put, "lab/a.csv");
    assert_eq!(counts, [added(OLDER, false)]);
    assert!(!wakes(&calls));

    // A storage without versions keeps the replaced file and gets another one beside it.
    let mut put = overflowed("a.csv", Some(TEN_FILES));
    begin(&mut put).unwrap();
    let records = vec![None, recorded_for("a.csv"), None];
    put.next(values(records)).unwrap();
    put.next(stat(true, None)).unwrap();
    let path = tagged_path("lab/a.csv", put.version_id.unwrap());
    let turn = past_intent(&mut put);
    assert_eq!(plain_write(&turn).path, path);
    let (counts, _) = committed(&mut put, &path);
    assert_eq!(counts, [added(OLDER, true)]);
}

#[test]
fn keyless_record_stays() {
    // An older record names no key, but its exact path belongs to one key.
    let listed = aruna_core::structs::storage::backend_import::ExternalObject {
        key: "lab/a.csv".to_string(),
        size: 3,
        etag: None,
        modified_ms: None,
    };
    let row = ImportedObject::new(Ulid::from_parts(8, 8), &listed);
    let row = Value::from(row.to_bytes().unwrap());
    let mut put = overflowed("a.csv", Some(TEN_FILES));
    begin(&mut put).unwrap();
    let turn = put.next(values(vec![None, Some(row), None]));
    assert_eq!(stat_path(&turn), "lab/a.csv");
    // As with one provider bucket, such a file is kept beside the new one.
    put.next(stat(true, Some("v1"))).unwrap();
    let path = tagged_path("lab/a.csv", put.version_id.unwrap());
    let turn = past_intent(&mut put);
    assert_eq!(plain_write(&turn).path, path);
}

#[test]
fn folder_key_stays() {
    // A folder key is written at once, in the provider bucket that holds it already.
    for (held, path) in [(true, "lab/reports/"), (false, "lab-2/reports/")] {
        let mut put = overflowed("reports/", Some(TEN_FILES));
        begin(&mut put).unwrap();
        let record = recorded_for("reports/").filter(|_| held);
        put.next(values(vec![None, record, None])).unwrap();
        let turn = past_intent(&mut put);
        assert_eq!(plain_write(&turn).path, path);
        let (counts, _) = committed(&mut put, path);
        let import_id = if held { OLDER } else { OPEN };
        assert_eq!(counts, [added(import_id, !held)]);
    }
    // The folder was renamed, which keeps its file, so a new one of the name takes that file's
    // record over and adds none.
    let mut put = overflowed("reports/", Some(TEN_FILES));
    begin(&mut put).unwrap();
    put.next(values(vec![recorded_for("archive/"), None, None]))
        .unwrap();
    let turn = past_intent(&mut put);
    assert_eq!(plain_write(&turn).path, "lab-2/reports/");
    let (counts, _) = committed(&mut put, "lab-2/reports/");
    assert_eq!(counts, [added(OPEN, false)]);
}

#[test]
fn create_checks_older() {
    // The file of the key in an older provider bucket refuses a create there, and nothing is
    // written to the open one.
    let mut put = overflowed("a.csv", Some(TEN_FILES)).create_only();
    let turn = begin(&mut put);
    assert_eq!(read_spaces(&turn), [BLOB_HEAD_KEYSPACE]);
    put.next(row(None)).unwrap();
    let turn = put.next(values(vec![None, recorded_for("a.csv"), None]));
    assert_eq!(stat_path(&turn), "lab/a.csv");
    let turn = put.next(stat(true, Some("v1")));
    assert_eq!(turn.err(), Some(PutObjectError::ObjectExists));
}

/// The calls after the commit of a new file, given the counts before it.
fn after_commit(
    limits: BucketLimits,
    counts: Option<Value>,
    failed_ms: Option<u64>,
) -> Vec<IoCall> {
    let mut put = overflowed("a.csv", Some(limits));
    let failure = failed_ms.map(|at_ms| OpenFailure {
        reason: "access denied".to_string(),
        at_ms,
    });
    let overflow = put.config.routing.overflows.get_mut("bucket").unwrap();
    overflow.failure = failure;
    begin(&mut put).unwrap();
    put.next(values(vec![None, None, counts])).unwrap();
    put.next(stat(false, None)).unwrap();
    past_intent(&mut put).unwrap();
    committed(&mut put, "lab-2/a.csv").1
}

#[test]
fn last_file_wakes() {
    // The tenth file fills the bucket and asks for the next one; the ninth does not.
    assert!(!wakes(&after_commit(TEN_FILES, None, None)));
    assert!(!wakes(&after_commit(TEN_FILES, counted(8, 0), None)));
    assert!(wakes(&after_commit(TEN_FILES, counted(9, 0), None)));
    let bytes = BucketLimits {
        max_objects: None,
        max_bytes: Some(10),
    };
    assert!(!wakes(&after_commit(bytes, counted(20, 6), None)));
    assert!(wakes(&after_commit(bytes, counted(20, 7), None)));
    // A try that failed in the last minute holds the next one back.
    let recent = Some(NOW - OPEN_RETRY_MS + 1);
    assert!(!wakes(&after_commit(TEN_FILES, counted(9, 0), recent)));
    let older = Some(NOW - OPEN_RETRY_MS);
    assert!(wakes(&after_commit(TEN_FILES, counted(9, 0), older)));
}

#[test]
fn unlimited_calls_stay() {
    // Without limits one provider bucket is asked for its record only, and nothing is counted.
    let mut linked = overflowed("a.csv", None);
    linked.config.routing.imports.remove(0);
    let mut plain = overflowed("a.csv", None);
    plain.config.routing.imports.remove(0);
    plain.config.routing.overflows.clear();
    for mut put in [linked, plain] {
        let turn = begin(&mut put);
        assert_eq!(read_spaces(&turn), [IMPORTED_OBJECT_KEYSPACE]);
        let turn = put.next(row(None));
        assert_eq!(stat_path(&turn), "lab-2/a.csv");
        put.next(stat(false, None)).unwrap();
        past_intent(&mut put).unwrap();
        let (counts, calls) = committed(&mut put, "lab-2/a.csv");
        assert!(counts.is_empty() && !wakes(&calls));
    }
    // After the limits ended the buckets opened before stay, so both records are read.
    let turn = begin(&mut overflowed("a.csv", None));
    let spaces = [IMPORTED_OBJECT_KEYSPACE; 2];
    assert_eq!(read_spaces(&turn), spaces);
}

#[test]
fn released_file_counted() {
    // An upload that gives way to the current version's file is recorded until its release,
    // which takes it from the count again.
    let mut put = overflowed("a.csv", Some(TEN_FILES));
    begin(&mut put).unwrap();
    put.next(values(vec![None, None, counted(9, 0)])).unwrap();
    let id = put.version_id.unwrap();
    put.written_location = Some(written_at("lab-2/a.csv".to_string(), id));
    let counted = put.link_delta();
    assert_eq!(
        counted.map(|added| (added.objects, added.bytes)),
        Some((1, 3))
    );
    put.dedup = put.written_location.clone();
    assert_eq!(put.link_delta(), counted);
}
