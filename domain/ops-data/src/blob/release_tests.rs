//! Tests releasing replaced files: shared copies, aliases, tombstones and deletes after sync.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::*;
use aruna_core::calls::ChildOutcome;
use aruna_core::keyspaces::{
    BLOB_CLEANUP_KEYSPACE, PATHS_INDEX_KEYSPACE, RENAMED_ROW_KEYSPACE, STORAGE_BACKEND_KEYSPACE,
};
use aruna_core::structs::checksum::HASH_BLAKE3;
use aruna_core::structs::identity::realm::RealmId;
use aruna_core::structs::storage::cleanup::CleanupStrategy;
use aruna_core::structs::storage::format::{EncodingClass, StoredFormat, StoredLayout};
use aruna_core::structs::storage::group_backend::{GroupBackendKind, GroupStorage};
use aruna_core::structs::storage::usage::BucketCounters;
use aruna_ops_identity::groups::backends::backend_key;
use aruna_runner::driver::{DriverContext, drive};
use aruna_runner::testing::{RowChanges, child_changes};
use aruna_storage::storage::memory::MemoryStorage;
use std::collections::HashMap;
use std::time::SystemTime;
use tempfile::{TempDir, tempdir};

const IMPORT: Ulid = Ulid::from_parts(1, 1);
const VERSION: Ulid = Ulid::from_parts(2, 2);

async fn release_renamed(
    context: &DriverContext,
    location: BackendLocation,
    import_id: Ulid,
    version_id: Ulid,
    version: String,
) -> bool {
    let file = ReleaseFile {
        location,
        import_id,
        version_id,
        version,
        has_blob: context.blob_handle.is_some(),
        purged: false,
    };
    drive(ReleaseRenamedOperation::new(file), context)
        .await
        .unwrap_or(false)
}

/// Makes one storage call and waits for its answer.
#[derive(Debug, PartialEq)]
struct RunCall(Option<IoCall>);

impl Operation for RunCall {
    type Output = ();
    type Error = MigrationError;

    fn first(&mut self) -> Turn<()> {
        let call = self.0.take();
        call.map(Next::Call)
            .ok_or_else(|| MigrationError::Failed("called twice".to_string()))
    }

    fn next(&mut self, result: IoResult) -> Turn<()> {
        result.done()?;
        Ok(Next::Done(()))
    }
}

async fn claimed(
    context: &DriverContext,
    (key, index): (&Key, &Key),
    value: Option<&[u8]>,
) -> bool {
    let claim = Claim {
        key: key.clone(),
        index: index.clone(),
    };
    drive(RunCall(Some(claim_call(&claim, value))), context)
        .await
        .is_ok()
}

async fn synced(context: &DriverContext) -> bool {
    drive(RunCall(Some(IoCall::Sync)), context).await.is_ok()
}

async fn pinned(
    context: &DriverContext,
    location: &BackendLocation,
    version: &str,
) -> Result<Option<bool>, MigrationError> {
    drive(PinnedOperation::new(location, version), context).await
}

/// The file `v1` of the old location.
fn file() -> ReleaseFile {
    ReleaseFile {
        location: old(),
        import_id: IMPORT,
        version_id: VERSION,
        version: "v1".to_string(),
        has_blob: true,
        purged: false,
    }
}

async fn drop_row(context: &DriverContext, observed: Vec<u8>, counted: bool) -> bool {
    let drop = DropRowOperation::new(&file(), observed, counted);
    drive(drop, context).await.unwrap_or(false)
}

async fn drop_claims(context: &DriverContext, import_id: Ulid) -> Option<bool> {
    drive(DropClaimsOperation::new(import_id), context)
        .await
        .ok()
}

async fn read_value(
    context: &DriverContext,
    key_space: &'static str,
    key: Key,
) -> Result<Option<Vec<u8>>, String> {
    let read = StorageEffect::Read {
        key_space,
        key,
        txn_id: None,
    };
    match context.storage_handle.send_storage_effect(read).await {
        Event::Storage(StorageEvent::ReadResult { value, .. }) => {
            Ok(value.map(|value| value.to_vec()))
        }
        other => Err(other.label().to_string()),
    }
}

// Without a backend version a file under another name stays in its storage. Its records go at
// once, also where the storage keeps every file, or a later look would join it again.
#[tokio::test]
async fn unnamed_unversioned_stays() {
    let (_dir, context) = setup();
    let BackendRef::Group(backend_id) = old().backend else {
        panic!("a tenant's storage");
    };
    let storage = GroupStorage {
        backend_id,
        group_id: Ulid::from_parts(6, 6),
        name: "tenant".to_string(),
        kind: GroupBackendKind::S3,
        public_config: HashMap::new(),
        created_at: SystemTime::UNIX_EPOCH,
        updated_at: SystemTime::UNIX_EPOCH,
        created_by: Default::default(),
        disabled: false,
        cleanup: CleanupStrategy::Retain,
    };
    let key = backend_key(backend_id);
    let value = storage.to_bytes().unwrap();
    put(&context, STORAGE_BACKEND_KEYSPACE, key, value).await;
    let key: Key = old().location_key().unwrap().to_bytes().into();
    let value = old().to_bytes().unwrap();
    put(&context, BLOB_LOCATIONS_KEYSPACE, key.clone(), value).await;
    let other = Ulid::from_parts(9, 9);
    assert!(release_renamed(&context, old(), IMPORT, other, String::new()).await);
    let left = read_value(&context, BLOB_LOCATIONS_KEYSPACE, key).await;
    assert_eq!(left, Ok(None));
    let cleanup = StorageEffect::Iter {
        key_space: BLOB_CLEANUP_KEYSPACE,
        prefix: None,
        start: None,
        limit: 1,
        txn_id: None,
    };
    let event = context.storage_handle.send_storage_effect(cleanup).await;
    let Event::Storage(StorageEvent::IterResult { values, .. }) = event else {
        panic!("no answer of the cleanup queue");
    };
    assert!(values.is_empty(), "the file is not queued for deletion");
}

#[test]
fn tombstone_ends_release() {
    let mut release = ReleaseRenamedOperation::new(file());
    assert!(matches!(release.first(), Ok(Next::Call(IoCall::Read(_)))));
    let answer = IoResult::Values(vec![Some(Value::from(TOMBSTONE.to_vec()))]);
    // The file is gone; only what a stop left of its path is still looked for.
    let claim = file().claim().unwrap();
    let forget = IoCall::child(ForgetDeletedOperation::new(file(), claim));
    assert_eq!(release.next(answer), Ok(Next::Call(forget)));
    assert_eq!(release.step, ReleaseStep::Tail);
}

// A claim another release completed since it was read keeps its tombstone.
#[test]
fn late_tombstone_stays() {
    let file = ReleaseFile {
        location: old(),
        import_id: IMPORT,
        version_id: VERSION,
        version: "v1".to_string(),
        purged: false,
        has_blob: true,
    };
    let mut release = ReleaseRenamedOperation::new(file);
    release.first().unwrap();
    let turn = release.next(IoResult::Values(vec![None]));
    let Ok(Next::Call(claim)) = turn else {
        panic!("expected the claim");
    };
    let completed = child_changes(claim, |_| Some(Value::from(TOMBSTONE.to_vec())));
    assert_eq!(completed, RowChanges::default());
    let changed = IoResult::Child(ChildOutcome::new(Ok::<_, IoError>(false)));
    assert_eq!(release.next(changed), Ok(Next::Done(false)));
}

#[test]
fn changed_row_kept() {
    let mut drop = DropRowOperation::new(&file(), vec![2], true);
    drop.first().unwrap();
    let answer = IoResult::Values(vec![Some(Value::from(vec![3]))]);
    assert_eq!(drop.next(answer), Ok(Next::Done(true)));
}

#[test]
fn replaced_version_goes() {
    // A new file took the path before the release ran. The purged backend version still goes,
    // without the row of the new one; without versions the file there is the new one and stays.
    let row = ImportedObject::written(Ulid::from_parts(9, 9), "in/a.csv".to_string(), 3, None);
    let row: Value = row.to_bytes().unwrap().into();
    let read = |file: ReleaseFile| {
        let mut release = ReleaseClaimedOperation::new(file.clone(), file.claim().unwrap());
        let turn = release.row_read(Some(row.clone()));
        (release.observed, turn)
    };
    let purged = ReleaseFile {
        purged: true,
        ..file()
    };
    let (observed, turn) = read(purged.clone());
    assert!(observed.is_none() && matches!(turn, Ok(Next::Call(IoCall::Child(_)))));
    let unversioned = ReleaseFile {
        version: String::new(),
        ..purged
    };
    for kept in [unversioned, file()] {
        assert_eq!(read(kept).1, Ok(Next::Done(Released::Kept)));
    }
}

#[test]
fn purged_row_waits() {
    // The row of a purged file waits for what the provider shows at its path.
    let purged = ReleaseFile {
        purged: true,
        ..file()
    };
    let stat = |location: Option<BackendLocation>| BlobEvent::ExternalStat {
        version: location.is_some().then(|| "v0".to_string()),
        etag: None,
        location,
    };
    let failed = || BlobEvent::Error(BlobError::ReadError("timed out".to_string()));
    for (event, answered) in [(stat(Some(old())), true), (failed(), false)] {
        let mut settle = SettleRowOperation::new(&purged, vec![2], true);
        let look = Effect::blob(BlobEffect::StatExternal {
            resolved: ResolvedBackend::new(old().backend, None),
            path: old().backend_path,
            created_by: old().created_by,
        });
        assert_eq!(settle.first(), Ok(Next::Call(look.into())));
        let turn = settle.next(IoResult::Event(Box::new(Event::blob(event))));
        match answered {
            true => assert!(matches!(turn, Ok(Next::Call(IoCall::Child(_))))),
            false => assert_eq!(turn, Ok(Next::Done(false))),
        }
    }
    // Under the deleted version of a purged or renamed file may lie the empty reservation of
    // its write, which goes too. The row of a purged file waits for that, that of a renamed one
    // does not, but its release comes again.
    let reservation = || {
        IoCall::from(Effect::blob(BlobEffect::DropReservation {
            backend: old().backend,
            path: old().backend_path,
            version_id: VERSION.max(old().ulid),
            older: true,
        }))
    };
    let answer = |event| IoResult::Event(Box::new(Event::blob(event)));
    for (event, dropped) in [(BlobEvent::DeleteFinished, true), (failed(), false)] {
        let mut settle = SettleRowOperation::new(&purged, vec![2], true);
        settle.first().unwrap();
        let turn = settle.next(answer(stat(None)));
        assert_eq!(turn, Ok(Next::Call(reservation())));
        match settle.next(answer(event)) {
            Ok(Next::Call(IoCall::Child(_))) => assert!(dropped),
            turn => assert_eq!((turn, dropped), (Ok(Next::Done(false)), false)),
        }
    }
    let mut renamed = SettleRowOperation::new(&file(), vec![2], true);
    assert_eq!(renamed.first(), Ok(Next::Call(reservation())));
    let turn = renamed.next(answer(failed()));
    assert!(matches!(turn, Ok(Next::Call(IoCall::Child(_)))));
    let dropped = ChildOutcome::new(Ok::<_, MigrationError>(true));
    assert_eq!(
        renamed.next(IoResult::Child(dropped)),
        Ok(Next::Done(false))
    );
    // A file without a row, as in a write folder of its own, leaves no reservation either.
    let mut bare = ReleaseClaimedOperation::new(purged.clone(), purged.claim().unwrap());
    bare.step = ClaimedStep::TombstoneSynced;
    let turn = bare.next(IoResult::Done);
    assert_eq!(turn, Ok(Next::Call(reservation())));
    let turn = bare.next(answer(failed()));
    assert_eq!(turn, Ok(Next::Done(Released::Retry)));
    // After a stop the tombstone is there, and the reservation still goes, of a renamed one too.
    for deleted in [&purged, &file()] {
        for (event, freed) in [(BlobEvent::DeleteFinished, true), (failed(), false)] {
            let mut again = ReleaseRenamedOperation::new(deleted.clone());
            again.first().unwrap();
            let tombstone = Some(TOMBSTONE.to_vec().into());
            let turn = again.next(IoResult::Values(vec![tombstone]));
            assert!(matches!(turn, Ok(Next::Call(IoCall::Child(_)))));
            let claim = deleted.claim().unwrap();
            let mut forget = ForgetDeletedOperation::new(deleted.clone(), claim);
            forget.first().unwrap();
            forget.next(IoResult::Values(vec![None, None])).unwrap();
            let pinned = ChildOutcome::new(Ok::<_, MigrationError>(Some(false)));
            let turn = forget.next(IoResult::Child(pinned));
            assert_eq!(turn, Ok(Next::Call(reservation())));
            assert_eq!(forget.next(answer(event)), Ok(Next::Done(freed)));
        }
    }
    // The row of a folder goes without a look at its path.
    let mut folder = purged;
    folder.location.backend_path = "raw/".to_string();
    let mut settle = SettleRowOperation::new(&folder, vec![2], true);
    assert!(matches!(settle.first(), Ok(Next::Call(IoCall::Child(_)))));
}

fn setup() -> (TempDir, DriverContext) {
    let dir = tempdir().unwrap();
    let storage = MemoryStorage::open();
    let context = DriverContext {
        storage_handle: storage,
        net_handle: None,
        blob_handle: None,
        graph_handle: None,
        task_handle: None,
        compute_handle: None,
        outbound_handle: None,
        vfs_handle: None,
        jobs_runtime: None,
        query_handle: None,
    };
    (dir, context)
}

fn old() -> BackendLocation {
    let ulid = Ulid::from_parts(3, 3);
    BackendLocation {
        backend: BackendRef::Group(Ulid::from_parts(4, 4)),
        storage_class: None,
        root: String::new(),
        storage_bucket: String::new(),
        backend_path: format!("raw/{VERSION}_a.csv"),
        ulid,
        format: StoredFormat {
            layout: StoredLayout::Plain(ulid),
            ..StoredFormat::default()
        },
        created_by: Default::default(),
        created_at: SystemTime::UNIX_EPOCH,
        staging: false,
        partial: false,
        blob_size: 3,
        hashes: HashMap::from([(HASH_BLAKE3.to_string(), vec![7u8; 32])]),
    }
}

async fn put(context: &DriverContext, key_space: &'static str, key: Key, value: Vec<u8>) {
    let write = StorageEffect::Write {
        key_space,
        key,
        value: value.into(),
        txn_id: None,
    };
    let event = context.storage_handle.send_storage_effect(write).await;
    assert!(matches!(
        event,
        Event::Storage(StorageEvent::WriteResult { .. })
    ));
}

async fn row(context: &DriverContext, import_id: Ulid) -> Option<Vec<u8>> {
    let key = object_key(import_id, &old().backend_path);
    read_value(context, IMPORTED_OBJECT_KEYSPACE, key)
        .await
        .unwrap()
}

async fn renamed_row(context: &DriverContext, import_id: Ulid) {
    let row = ImportedObject::written(VERSION, "in/a.csv".to_string(), 3, None);
    let key = object_key(import_id, &old().backend_path);
    put(
        context,
        IMPORTED_OBJECT_KEYSPACE,
        key,
        row.to_bytes().unwrap(),
    )
    .await;
}

async fn release(context: &DriverContext) -> bool {
    release_renamed(context, old(), IMPORT, VERSION, "v1".to_string()).await
}

/// A version of the same bytes on the old file's storage, stored with `encoding`.
async fn alias_version(context: &DriverContext, encoding: EncodingClass) {
    alias_on(context, old().backend, encoding).await;
}

async fn alias_on(context: &DriverContext, backend: BackendRef, encoding: EncodingClass) {
    let successor = VersionKey::new("b", "in/a.csv", Ulid::from_parts(5, 5));
    let version = BlobVersion::materialized(
        [7u8; 32],
        backend,
        encoding,
        SystemTime::UNIX_EPOCH,
        Default::default(),
        None,
    );
    let key = successor.to_bytes().unwrap().into();
    put(
        context,
        BLOB_VERSIONS_KEYSPACE,
        key,
        version.to_bytes().unwrap(),
    )
    .await;
    let node = iroh::SecretKey::from_bytes(&[1u8; 32]).public();
    let alias = HashIndex::new(
        [7u8; 32],
        successor.version_id,
        RealmId::from_bytes([1u8; 32]),
        Ulid::from_parts(6, 6),
        node,
        "b",
        "in/a.csv",
    );
    let alias = alias.to_bytes().unwrap().into();
    put(context, PATHS_INDEX_KEYSPACE, alias, Vec::new()).await;
}

#[tokio::test]
async fn keeps_shared_copy() {
    // A successor version that still names the old copy keeps the file and its row.
    let (_dir, context) = setup();
    renamed_row(&context, IMPORT).await;
    let encoding = old().format.encoding();
    assert!(matches!(encoding, EncodingClass::Plain { .. }));
    alias_version(&context, encoding).await;
    assert!(release(&context).await);
    assert!(row(&context, IMPORT).await.is_some());
}

#[tokio::test]
async fn keeps_literal_alias() {
    // A literal-name import reads the same file through its own raw location.
    let (_dir, context) = setup();
    renamed_row(&context, IMPORT).await;
    alias_version(&context, EncodingClass::Raw).await;
    let mut raw = old();
    raw.format = StoredFormat::default();
    let key = raw.location_key().unwrap().to_bytes().into();
    put(
        &context,
        BLOB_LOCATIONS_KEYSPACE,
        key,
        raw.to_bytes().unwrap(),
    )
    .await;
    assert!(release(&context).await);
    assert!(row(&context, IMPORT).await.is_some());

    // A raw copy elsewhere on the storage does not keep the file.
    let (_dir, context) = setup();
    renamed_row(&context, IMPORT).await;
    alias_version(&context, EncodingClass::Raw).await;
    raw.backend_path = "raw/a.csv".to_string();
    let key = raw.location_key().unwrap().to_bytes().into();
    put(
        &context,
        BLOB_LOCATIONS_KEYSPACE,
        key,
        raw.to_bytes().unwrap(),
    )
    .await;
    assert!(!release(&context).await);
}

#[tokio::test]
async fn keeps_shared_bucket() {
    // Another storage record names the same provider bucket, below another root, and its import
    // reads the same backend version. A copy of the bytes elsewhere holds nothing back.
    for (version, kept) in [("v1", true), ("v7", false)] {
        let (_dir, context) = setup();
        let mut other = old();
        other.backend = BackendRef::Group(Ulid::from_parts(8, 8));
        (other.root, other.backend_path) = ("raw".to_string(), "a.csv".to_string());
        other.ulid = Ulid::from_parts(8, 9);
        other.format = StoredFormat::default();
        alias_on(&context, other.backend.clone(), EncodingClass::Raw).await;
        let key = other.location_key().unwrap().to_bytes().into();
        let row = other.to_bytes().unwrap();
        put(&context, BLOB_LOCATIONS_KEYSPACE, key, row).await;
        let key = version_key(other.ulid).to_vec().into();
        put(&context, BACKEND_VERSION_KEYSPACE, key, version.into()).await;
        let read = ReferencedOperation::new(&file());
        assert_eq!(drive(read, &context).await.unwrap(), kept, "{version}");
        if kept {
            continue;
        }
        // A second copy that the other import registered for its version may be read next.
        let mut rule = shared_rule(Ulid::from_parts(8, 8));
        (rule.backend_id, rule.bucket) = (Ulid::from_parts(8, 8), "b".to_string());
        put(
            &context,
            BACKEND_IMPORT_KEYSPACE,
            rule.key(),
            rule.to_bytes().unwrap(),
        )
        .await;
        let id = Ulid::from_parts(5, 5);
        let row = ImportedObject::written(id, "in/a.csv".to_string(), 3, None);
        let key = object_key(rule.import_id, "second.csv");
        put(
            &context,
            IMPORTED_OBJECT_KEYSPACE,
            key,
            row.to_bytes().unwrap(),
        )
        .await;
        (other.backend_path, other.ulid) = ("second.csv".to_string(), Ulid::from_parts(8, 10));
        let object = VersionKey::object_prefix("b", "in/a.csv").unwrap();
        let index = [&rule.import_id.to_bytes()[..], &object, b"second.csv"].concat();
        put(
            &context,
            RENAMED_ROW_KEYSPACE,
            index.into(),
            other.to_bytes().unwrap(),
        )
        .await;
        let key = version_key(other.ulid).to_vec().into();
        put(&context, BACKEND_VERSION_KEYSPACE, key, b"v1".to_vec()).await;
        let read = ReferencedOperation::new(&file());
        assert!(drive(read, &context).await.unwrap());
    }
}

#[tokio::test]
async fn shared_unversioned_copy() {
    // Without versions a file that another storage record names by its bucket and path stays.
    let bucket = (GroupBackendKind::S3, Some("data"));
    let folder = (GroupBackendKind::Fs, None);
    let name = format!("{VERSION}_a.csv");
    let same = format!("raw/{name}");
    let split = format!("data/raw/{name}");
    let rooted = format!("data/{name}");
    let whole = (GroupBackendKind::S3, None);
    for (own, other, root, path, kept) in [
        (bucket, bucket, "", &same, true),
        (bucket, bucket, "/raw/", &name, true),
        // The first folder of a storage without a bucket names the bucket, also above its root.
        (bucket, whole, "", &split, true),
        (bucket, whole, "raw", &rooted, true),
        (bucket, whole, "raw", &split, false),
        (bucket, whole, "", &same, false),
        (whole, (GroupBackendKind::S3, Some("raw")), "", &name, true),
        // The same bytes in another folder or bucket are another file.
        (bucket, bucket, "mirror", &same, false),
        (
            bucket,
            (GroupBackendKind::S3, Some("mirror")),
            "",
            &same,
            false,
        ),
        // One import root of the node may lie in the other.
        (folder, folder, "", &split, true),
        (folder, folder, "", &name, true),
        (folder, folder, "mirror", &name, false),
    ] {
        let (_dir, context) = setup();
        let mut copy = old();
        copy.backend = BackendRef::Group(Ulid::from_parts(8, 8));
        (copy.root, copy.backend_path) = (root.to_string(), path.clone());
        copy.ulid = Ulid::from_parts(8, 9);
        copy.format = StoredFormat::default();
        storage(&context, &old().backend, own).await;
        storage(&context, &copy.backend, other).await;
        alias_on(&context, copy.backend.clone(), EncodingClass::Raw).await;
        let key = copy.location_key().unwrap().to_bytes().into();
        let row = copy.to_bytes().unwrap();
        put(&context, BLOB_LOCATIONS_KEYSPACE, key, row).await;
        let purged = ReleaseFile {
            version: String::new(),
            purged: true,
            ..file()
        };
        let read = drive(ReferencedOperation::new(&purged), &context).await;
        assert_eq!(read.unwrap(), kept, "{own:?} {other:?} {copy}");
    }
}

async fn storage(
    context: &DriverContext,
    backend: &BackendRef,
    (kind, bucket): (GroupBackendKind, Option<&str>),
) {
    let BackendRef::Group(backend_id) = *backend else {
        panic!("a storage of a group");
    };
    let bucket = bucket.map(|bucket| ("bucket".to_string(), bucket.to_string()));
    let record = GroupStorage {
        backend_id,
        group_id: Ulid::from_parts(6, 6),
        name: "tenant".to_string(),
        kind,
        public_config: bucket.into_iter().collect(),
        created_at: SystemTime::UNIX_EPOCH,
        updated_at: SystemTime::UNIX_EPOCH,
        created_by: Default::default(),
        disabled: false,
        cleanup: Default::default(),
    };
    let row = record.to_bytes().unwrap();
    put(
        context,
        STORAGE_BACKEND_KEYSPACE,
        backend_key(backend_id),
        row,
    )
    .await;
}

fn shared_rule(import_id: Ulid) -> BackendImport {
    BackendImport {
        import_id,
        group_id: Ulid::from_parts(6, 6),
        backend_id: Ulid::from_parts(4, 4),
        backend_prefix: "raw/".to_string(),
        bucket: "c".to_string(),
        key_prefix: String::new(),
        schedule: None,
        created_by: Default::default(),
        created_at: SystemTime::UNIX_EPOCH,
        updated_at: SystemTime::UNIX_EPOCH,
        last_job: None,
        last_started_ms: None,
        write_backend_id: None,
        write_prefix: None,
        write_pattern: "{dir}{name}".to_string(),
    }
}

#[tokio::test]
async fn keeps_shared_file() {
    // Another rule on the same storage, as one sharing the folder, still lists the file.
    let (_dir, context) = setup();
    renamed_row(&context, IMPORT).await;
    let other = Ulid::from_parts(8, 8);
    let rule = shared_rule(other);
    put(
        &context,
        BACKEND_IMPORT_KEYSPACE,
        rule.key(),
        rule.to_bytes().unwrap(),
    )
    .await;
    renamed_row(&context, other).await;
    assert!(release(&context).await);
    assert!(row(&context, IMPORT).await.is_some());

    // Without any reference the delete waits for the blob storage.
    let (_dir, context) = setup();
    renamed_row(&context, IMPORT).await;
    assert!(!release(&context).await);
    assert!(row(&context, IMPORT).await.is_some());
}

#[tokio::test]
async fn waits_for_locations() {
    // A stored location of the file, referenced or not, keeps the release waiting.
    let (_dir, context) = setup();
    assert_eq!(pinned(&context, &old(), "v1").await.unwrap(), Some(false));
    // The rename's own old location is retired by the release, so it does not pin.
    let own = old().location_key().unwrap().to_bytes().into();
    put(
        &context,
        BLOB_LOCATIONS_KEYSPACE,
        own,
        old().to_bytes().unwrap(),
    )
    .await;
    assert_eq!(pinned(&context, &old(), "v1").await.unwrap(), Some(false));
    let mut raw = old();
    raw.format = StoredFormat::default();
    raw.backend_path = "raw/elsewhere.csv".to_string();
    let key = raw.location_key().unwrap().to_bytes().into();
    put(
        &context,
        BLOB_LOCATIONS_KEYSPACE,
        key,
        raw.to_bytes().unwrap(),
    )
    .await;
    assert_eq!(pinned(&context, &old(), "v1").await.unwrap(), Some(false));
    raw.backend_path = old().backend_path;
    let key = raw.location_key().unwrap().to_bytes().into();
    put(
        &context,
        BLOB_LOCATIONS_KEYSPACE,
        key,
        raw.to_bytes().unwrap(),
    )
    .await;
    assert_eq!(pinned(&context, &old(), "v1").await.unwrap(), None);
    renamed_row(&context, IMPORT).await;
    assert!(!release(&context).await);
    assert!(row(&context, IMPORT).await.is_some());
    // A row of another backend version at the path reads other bytes: no pin, but the
    // path stays in use.
    let other = version_key(raw.ulid).to_vec();
    let value = b"v0".to_vec();
    put(&context, BACKEND_VERSION_KEYSPACE, other.into(), value).await;
    assert_eq!(pinned(&context, &old(), "v1").await.unwrap(), Some(true));
}

#[tokio::test]
async fn claims_before_delete() {
    // The claim of the backend version stays while the release waits and goes once it ends.
    let claim = claim_key(&old(), "v1").unwrap();
    let (_dir, context) = setup();
    renamed_row(&context, IMPORT).await;
    assert!(!release(&context).await);
    let space = DELETE_CLAIM_KEYSPACE;
    assert!(
        read_value(&context, space, claim.clone())
            .await
            .unwrap()
            .is_some()
    );
    alias_version(&context, old().format.encoding()).await;
    assert!(release(&context).await);
    assert!(read_value(&context, space, claim).await.unwrap().is_none());
}

#[tokio::test]
async fn keeps_plain_unversioned() {
    // Without a backend version a file whose name only contains the id stays untouched.
    let (_dir, context) = setup();
    let mut location = old();
    location.backend_path = format!("raw/backup-{VERSION}.csv");
    let released = release_renamed(&context, location.clone(), IMPORT, VERSION, String::new());
    assert!(released.await);
    let claim = claim_key(&location, "").unwrap();
    let stored = read_value(&context, DELETE_CLAIM_KEYSPACE, claim).await;
    assert!(stored.unwrap().is_none());
}

#[tokio::test]
async fn finishes_unversioned_tombstones() {
    // A tombstone left by a crash is finished without another delete: row and claim go.
    let (_dir, context) = setup();
    let claim = claim_key(&old(), "").unwrap();
    let index: Key = [&IMPORT.to_bytes()[..], &claim[..]].concat().into();
    assert!(claimed(&context, (&claim, &index), Some(TOMBSTONE)).await);
    renamed_row(&context, IMPORT).await;
    let released = release_renamed(&context, old(), IMPORT, VERSION, String::new());
    assert!(released.await);
    assert!(row(&context, IMPORT).await.is_none());
    let stored = read_value(&context, DELETE_CLAIM_KEYSPACE, claim).await;
    assert!(stored.unwrap().is_none());
}

#[tokio::test]
async fn keeps_tombstones() {
    // A replay after the bytes went never clears their tombstone, also when the path
    // holds something else that a version reads now.
    let (_dir, context) = setup();
    let claim = claim_key(&old(), "v1").unwrap();
    let index: Key = [&IMPORT.to_bytes()[..], &claim[..]].concat().into();
    assert!(claimed(&context, (&claim, &index), Some(TOMBSTONE)).await);
    alias_version(&context, old().format.encoding()).await;
    renamed_row(&context, IMPORT).await;
    // Without blob storage nothing tells whether the path is free, so only the row goes.
    assert!(!release(&context).await);
    assert!(row(&context, IMPORT).await.is_none());
    let stored = read_value(&context, DELETE_CLAIM_KEYSPACE, claim)
        .await
        .unwrap();
    assert_eq!(stored.as_deref(), Some(TOMBSTONE));
}

#[tokio::test]
async fn purged_tombstone_retried() {
    // The file is gone, but nothing told what its path holds now, so the release looks again.
    let (_dir, context) = setup();
    let claim = claim_key(&old(), "v1").unwrap();
    let index: Key = [&IMPORT.to_bytes()[..], &claim[..]].concat().into();
    assert!(claimed(&context, (&claim, &index), Some(TOMBSTONE)).await);
    renamed_row(&context, IMPORT).await;
    let purged = ReleaseFile {
        purged: true,
        ..file()
    };
    let release = || drive(ReleaseRenamedOperation::new(purged.clone()), &context);
    assert!(!release().await.unwrap());
    assert!(row(&context, IMPORT).await.is_some());
    // A row that names another version by now is not this file's to drop.
    let other = ImportedObject::written(Ulid::from_parts(9, 9), "in/a.csv".to_string(), 3, None);
    let key = object_key(IMPORT, &old().backend_path);
    let space = IMPORTED_OBJECT_KEYSPACE;
    put(&context, space, key, other.to_bytes().unwrap()).await;
    assert!(release().await.unwrap());
}

#[tokio::test]
async fn finishes_sent_deletes() {
    // A delete that was sent keeps its claim until it is finished, also when a version now
    // reads the path; without the blob storage it waits.
    let (_dir, context) = setup();
    let claim = claim_key(&old(), "v1").unwrap();
    let index: Key = [&IMPORT.to_bytes()[..], &claim[..]].concat().into();
    assert!(claimed(&context, (&claim, &index), Some(DELETING)).await);
    alias_version(&context, old().format.encoding()).await;
    assert!(!release(&context).await);
    let stored = read_value(&context, DELETE_CLAIM_KEYSPACE, claim.clone())
        .await
        .unwrap();
    assert_eq!(stored.as_deref(), Some(DELETING));
    // A removed rule keeps the claim until its delete is finished, then drops it.
    assert_eq!(drop_claims(&context, IMPORT).await, Some(false));
    let kept = read_value(&context, CLAIM_INDEX_KEYSPACE, index.clone()).await;
    assert!(kept.unwrap().is_some());
    assert!(claimed(&context, (&claim, &index), Some(TOMBSTONE)).await);
    assert_eq!(drop_claims(&context, IMPORT).await, Some(false));
    assert_eq!(drop_claims(&context, IMPORT).await, Some(true));
}

#[tokio::test]
async fn left_file_freed() {
    // A file that stays gives its unsent claim free, so its version can be read and linked again.
    // After a delete that was sent the release waits.
    let work = BlobCleanupWork::ReleaseRenamed {
        location: old(),
        import_id: IMPORT,
        version_id: file().version_id,
        version: "v1".to_string(),
    };
    let claim = claim_key(&old(), "v1").unwrap();
    let index: Key = [&IMPORT.to_bytes()[..], &claim[..]].concat().into();
    for (held, ends) in [
        (None, true),
        (Some(PENDING), true),
        (Some(DELETING), false),
        (Some(TOMBSTONE), true),
    ] {
        let (_dir, context) = setup();
        if held.is_some() {
            assert!(claimed(&context, (&claim, &index), held).await);
        }
        let leave = LeaveFileOperation::new(&work).unwrap();
        assert_eq!(drive(leave, &context).await.unwrap(), ends, "{held:?}");
        let stored = read_value(&context, DELETE_CLAIM_KEYSPACE, claim.clone()).await;
        let expected = held.filter(|held| *held != PENDING);
        assert_eq!(stored.unwrap().as_deref(), expected);
    }
    let other = BlobCleanupWork::DeleteBlob { location: old() };
    assert_eq!(LeaveFileOperation::new(&other), None);
}

#[tokio::test]
async fn drops_rule_claims() {
    // A removed rule's claims and tombstones go page by page, and only that rule's.
    let (_dir, context) = setup();
    let claim = claim_key(&old(), "v1").unwrap();
    let other = Ulid::from_parts(8, 8);
    for import in [IMPORT, other] {
        let index: Key = [&import.to_bytes()[..], &claim[..]].concat().into();
        assert!(claimed(&context, (&claim, &index), Some(PENDING)).await);
    }
    assert_eq!(drop_claims(&context, IMPORT).await, Some(false));
    assert_eq!(drop_claims(&context, IMPORT).await, Some(true));
    let index: Key = [&other.to_bytes()[..], &claim[..]].concat().into();
    let kept = read_value(&context, CLAIM_INDEX_KEYSPACE, index)
        .await
        .unwrap();
    assert!(kept.is_some());
}

#[tokio::test]
async fn syncs_before_delete() {
    // The node storage answers the sync the release waits for before it deletes the file.
    let (_dir, context) = setup();
    assert!(synced(&context).await);
}

#[tokio::test]
async fn drops_unchanged_row() {
    let (_dir, context) = setup();
    renamed_row(&context, IMPORT).await;
    counts_files(&context, 4, 10).await;
    // An import replaced the row after it was read, so the new row and its count stay.
    assert!(drop_row(&context, b"older".to_vec(), true).await);
    assert!(row(&context, IMPORT).await.is_some());
    assert_eq!(counted(&context).await, Some((4, 10)));
    let observed = row(&context, IMPORT).await.unwrap();
    assert!(drop_row(&context, observed.clone(), true).await);
    assert!(row(&context, IMPORT).await.is_none());
    assert_eq!(counted(&context).await, Some((3, 7)));
    // A second drop finds no row and takes nothing more.
    assert!(drop_row(&context, observed, true).await);
    assert_eq!(counted(&context).await, Some((3, 7)));
}

#[tokio::test]
async fn left_file_recorded() {
    // Another file at the path keeps the row, which an import would else register as new, and
    // the count takes its size. Once that file is gone too, the row and its count go.
    let (_dir, context) = setup();
    renamed_row(&context, IMPORT).await;
    counts_files(&context, 4, 10).await;
    for (left, after) in [(Some(5), (4, 12)), (None, (3, 7))] {
        let observed = row(&context, IMPORT).await.unwrap();
        let mut drop = DropRowOperation::new(&file(), observed, true);
        drop.left = left;
        assert!(drive(drop, &context).await.unwrap());
        let row = row(&context, IMPORT).await;
        let row = row.map(|row| ImportedObject::from_bytes(&row).unwrap());
        let found = row.map(|row| (row.version_id, row.size));
        assert_eq!(found, left.map(|size| (VERSION, size)));
        assert_eq!(counted(&context).await, Some(after));
    }
}

#[tokio::test]
async fn deleted_file_uncounted() {
    // The file of a finished delete leaves the count of a provider bucket with limits. Without
    // limits there is no count, and none appears.
    for before in [Some((4, 10)), None] {
        let (_dir, context) = setup();
        let claim = claim_key(&old(), "").unwrap();
        let index: Key = [&IMPORT.to_bytes()[..], &claim[..]].concat().into();
        assert!(claimed(&context, (&claim, &index), Some(TOMBSTONE)).await);
        renamed_row(&context, IMPORT).await;
        if let Some((objects, bytes)) = before {
            counts_files(&context, objects, bytes).await;
        }
        // The cleanup may run again after a crash; the file leaves the count once.
        for _ in 0..2 {
            let released = release_renamed(&context, old(), IMPORT, VERSION, String::new());
            released.await;
            assert!(row(&context, IMPORT).await.is_none());
            let after = before.map(|(objects, bytes)| (objects - 1, bytes - 3));
            assert_eq!(counted(&context).await, after);
        }
    }
}

/// Stores that the provider bucket of the rule holds `objects` files with `logical_bytes`.
async fn counts_files(context: &DriverContext, objects: u64, logical_bytes: u64) {
    let counts = BucketCounters {
        objects,
        logical_bytes,
        ..Default::default()
    };
    let (space, value) = (IMPORT_COUNT_KEYSPACE, counts.to_bytes().unwrap());
    put(context, space, count_key(IMPORT), value).await;
}

/// The files and bytes counted for the rule's provider bucket.
async fn counted(context: &DriverContext) -> Option<(u64, u64)> {
    let row = read_value(context, IMPORT_COUNT_KEYSPACE, count_key(IMPORT)).await;
    let counts = BucketCounters::from_bytes(&row.unwrap()?).unwrap();
    Some((counts.objects, counts.logical_bytes))
}

// A storage that refused the delete kept the file, so its path is free for an import again.
#[test]
fn refused_delete_clears() {
    let mut release = ReleaseClaimedOperation::new(file(), file().claim().unwrap());
    let refused = Event::blob(BlobEvent::Error(BlobError::CleanupUnsupported));
    let Ok(Next::Call(clear)) = release.deleted(refused) else {
        panic!("expected the held claim delete");
    };
    let changes = child_changes(clear, |_| Some(Value::from(DELETING.to_vec())));
    assert_eq!(changes.deletes.len(), 2);
    let cleared = IoResult::Child(ChildOutcome::new(Ok::<_, IoError>(true)));
    let ended = release.next(cleared);
    assert!(matches!(ended, Ok(Next::Done(Released::Kept))));
}

// Without a version and an ETag nothing proves the bytes, so the file is kept before any mark.
#[test]
fn unproved_file_unmarked() {
    let mut unversioned = file();
    unversioned.version.clear();
    let claim = unversioned.claim().unwrap();
    let mut release = ReleaseClaimedOperation::new(unversioned, claim);
    release.step = ClaimedStep::RetireSynced;
    let ended = release.next(IoResult::Done);
    assert!(matches!(ended, Ok(Next::Done(Released::Kept))));
}

// The last step removes a claim only as it left it, for a kept file and for a forgotten one.
#[test]
fn changed_claim_stays() {
    let mut release = ReleaseRenamedOperation::new(file());
    release.first().unwrap();
    release.next(IoResult::Values(vec![None])).unwrap();
    release
        .next(IoResult::Child(ChildOutcome::new(Ok::<_, IoError>(true))))
        .unwrap();
    release.next(IoResult::Done).unwrap();
    let Ok(Next::Call(clear)) =
        release.next(IoResult::Child(ChildOutcome::new(Ok::<_, MigrationError>(
            Released::Kept,
        ))))
    else {
        panic!("expected the held claim delete");
    };
    assert_eq!(
        child_changes(clear, |_| Some(Value::from(DELETING.to_vec()))),
        RowChanges::default()
    );

    let mut unversioned = file();
    unversioned.version.clear();
    let claim = unversioned.claim().unwrap();
    let mut forget = ForgetDeletedOperation::new(unversioned, claim);
    let Ok(Next::Call(clear)) = forget.after_row() else {
        panic!("expected the held tombstone delete");
    };
    assert_eq!(
        child_changes(clear, |_| Some(Value::from(PENDING.to_vec()))),
        RowChanges::default()
    );
}
