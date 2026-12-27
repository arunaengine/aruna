//! Unit tests for the Aruna SMB backend: error mapping, credential spelling, job view and
//! distributed bucket refusal, cursors, revocations, write bodies and failed close retries.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::time::{Duration, SystemTime};

use aruna_core::effects::StorageEffect;
use aruna_core::events::{Event, StorageEvent};
use aruna_core::keyspaces::{NFS_STATE_KEYSPACE, S3_BUCKET_KEYSPACE, USER_ACCESS_KEYSPACE};
use aruna_core::structs::execution::job::identity::JobId;
use aruna_core::structs::storage::blob::UserAccess;
use aruna_core::structs::storage::distribution::{DistributionBinding, DistributionRevision};
use aruna_core::structs::storage::vfs::{
    BucketScope, FileIdentity, PendingCloseRecord, PublishAttempt, ReceiptChange, StageScope,
    VfsKey, VfsReceipt, VfsRecord,
};
use aruna_core::user::id::UserId;
use aruna_core::vfs_effects::InstanceSummary;
use aruna_ops_data::vfs::handles::{ListNext, ListResume, VfsEntry};
use aruna_ops_data::vfs::publish::{CloseOutcome, Published};
use aruna_ops_data::vfs::{CHUNK_BYTES, close_retry_done, completion_input, owns_publish};
use aruna_ops_work::jobs::workflow::input_view::ViewFrom;
use aruna_storage::storage::memory::MemoryStorage;
use futures_util::StreamExt;

use super::*;

/// The Ed25519 base point, a valid node public key.
const NODE_KEY: [u8; 32] = [
    0x58, 0x66, 0x66, 0x66, 0x66, 0x66, 0x66, 0x66, 0x66, 0x66, 0x66, 0x66, 0x66, 0x66, 0x66, 0x66,
    0x66, 0x66, 0x66, 0x66, 0x66, 0x66, 0x66, 0x66, 0x66, 0x66, 0x66, 0x66, 0x66, 0x66, 0x66, 0x66,
];

fn realm() -> RealmId {
    RealmId::from_bytes([1; 32])
}

fn node() -> NodeId {
    NodeId::from_bytes(&NODE_KEY).expect("the base point is a valid key")
}

fn backend(storage: aruna_storage::storage::handle::StorageHandle) -> ArunaSmbBackend {
    let driver = Arc::new(DriverContext::storage_only(storage));
    let config = ArunaSmbConfig {
        realm_id: realm(),
        node_id: node(),
        credential_key: CredentialEncryptionKey::random(),
    };
    ArunaSmbBackend::new(driver, config)
}

fn credential(access_key: &str) -> Credential {
    Credential {
        access_key: access_key.to_string(),
        principal: UserId::new(Ulid::generate(), realm()),
    }
}

async fn write_row(
    storage: &aruna_storage::storage::handle::StorageHandle,
    space: &'static str,
    key: &[u8],
    value: Vec<u8>,
) {
    storage
        .send_storage_effect(StorageEffect::Write {
            key_space: space,
            key: key.into(),
            value: value.into(),
            txn_id: None,
        })
        .await;
}

#[test]
fn vfs_errors_map() {
    let cases = [
        (VfsError::NotFound, BackendError::NotFound),
        (VfsError::Denied, BackendError::Denied),
        (VfsError::VaultLocked, BackendError::Denied),
        (VfsError::KeyRequired, BackendError::Denied),
        (VfsError::Quarantined, BackendError::Denied),
        (VfsError::Distributed, BackendError::Denied),
        (VfsError::InvalidName, BackendError::Invalid),
        (VfsError::NameTooLong, BackendError::NameTooLong),
        (VfsError::IsDirectory, BackendError::IsDirectory),
        (VfsError::NotDirectory, BackendError::NotDirectory),
        (VfsError::NotEmpty, BackendError::NotEmpty),
        (VfsError::Exists, BackendError::Exists),
        (VfsError::CrossExport, BackendError::CrossDevice),
        (VfsError::ReadOnly, BackendError::ReadOnly),
        (VfsError::QuotaExceeded, BackendError::DiskFull),
        (VfsError::NoSpace, BackendError::DiskFull),
        (VfsError::ShareViolation, BackendError::Sharing),
        (VfsError::Conflict, BackendError::Sharing),
        (VfsError::LockConflict, BackendError::LockConflict),
        (VfsError::DeletePending, BackendError::DeletePending),
        (VfsError::StaleHandle, BackendError::NotFound),
        (VfsError::ExpiredHandle, BackendError::NotFound),
    ];
    for (error, expected) in cases {
        assert_eq!(vfs_failure(error.clone()), expected, "{error:?}");
    }
    let fault = vfs_failure(VfsError::Storage("disk".into()));
    assert!(matches!(fault, BackendError::Internal(_)));
    assert_eq!(fault.status(), crate::status::INTERNAL_ERROR);
    assert_eq!(
        vfs_failure(VfsError::CrossExport).status(),
        crate::status::NOT_SAME_DEVICE
    );
    assert_eq!(
        vfs_failure(VfsError::ReadOnly).status(),
        crate::status::MEDIA_WRITE_PROTECTED
    );
    assert_eq!(
        vfs_failure(VfsError::NameTooLong).status(),
        crate::status::NAME_TOO_LONG
    );
}

#[test]
fn view_errors_map() {
    assert_eq!(view_failure(ViewError::NotFound), BackendError::NotFound);
    assert_eq!(
        view_failure(ViewError::MissingVersion),
        BackendError::NotFound
    );
    assert_eq!(view_failure(ViewError::Denied), BackendError::Denied);
    assert_eq!(view_failure(ViewError::Locked), BackendError::Denied);
    assert_eq!(view_failure(ViewError::KeyRequired), BackendError::Denied);
    assert_eq!(view_failure(ViewError::AmbiguousTree), BackendError::Denied);
    let unavailable = view_failure(ViewError::Unavailable("holder".into()));
    assert!(matches!(unavailable, BackendError::Internal(_)));
}

#[test]
fn lock_owner_folds() {
    let open_id = Ulid::from((7u128 << 64) | 5);
    assert_eq!(files::lock_owner(open_id), 7 ^ 5);
    assert_ne!(
        files::lock_owner(Ulid::generate()),
        files::lock_owner(Ulid::generate())
    );
}

/// An open of `old.txt` at `version_id`, before any change through another protocol.
fn joined_open(version_id: Option<Ulid>) -> FileOpen {
    let user = UserId::new(Ulid::generate(), realm());
    let info = BucketInfo {
        group_id: Ulid::generate(),
        created_at: SystemTime::now(),
        created_by: user,
        cors_configuration: None,
        storage_routing: Vec::new(),
        placement_policies: Vec::new(),
        placement_policy_generation: 0,
        compression: Default::default(),
        distribution: None,
    };
    let life_id = Ulid::generate();
    FileOpen {
        access_key: "AKUSER1".into(),
        bucket: "data".into(),
        incarnation: 1,
        key: "old.txt".into(),
        kind: HandleKind::File,
        open_id: Ulid::generate(),
        instance_id: 9,
        identity: HandleIdentity::File(FileIdentity::Committed { life_id }),
        version_id,
        write: true,
        delete_on_close: false,
        owner: StageOwner {
            user,
            access_key: "AKUSER1".into(),
            mount_id: Ulid::nil(),
            scope: StageScope::User,
        },
        auth: AuthContext::new(user, realm()),
        info,
        opened_ms: 0,
    }
}

/// The instance of `joined_open` after another protocol renamed it and published `base`.
fn renamed_instance(base: Option<Ulid>, life_id: Ulid) -> InstanceSummary {
    InstanceSummary {
        instance_id: 9,
        key: "dir/new.txt".into(),
        kind: HandleKind::File,
        handle_id: Some(4),
        identity: HandleIdentity::File(FileIdentity::Committed { life_id }),
        logical_size: 12,
        base_limit: 12,
        dirty: false,
        delete_pending: false,
        disposition_owner: None,
        open_count: 1,
        writer_count: 1,
        detached: None,
        stage_id: None,
        generation: 0,
        change: 0,
        base_version: base,
        edit_generation: 0,
        allows_delete: true,
        sealed_edit: None,
        draft: None,
        saving: false,
    }
}

#[test]
fn live_open_follows() {
    let (opened, published, life_id) = (Ulid::generate(), Ulid::generate(), Ulid::generate());
    let open = joined_open(Some(opened));
    let unchanged = files::current_open(&open, None);
    assert_eq!(unchanged.key, "old.txt");
    assert_eq!(unchanged.version_id, Some(opened));
    // A rename and publish through NFS move the open to the live name, life and version.
    let live = files::current_open(&open, Some(&renamed_instance(Some(published), life_id)));
    assert_eq!(live.key, "dir/new.txt");
    assert_eq!(live.version_id, Some(published));
    let committed = HandleIdentity::File(FileIdentity::Committed { life_id });
    assert_eq!(live.identity, committed);
    assert_eq!(
        (live.instance_id, live.open_id),
        (open.instance_id, open.open_id)
    );
    // An instance without a published base keeps the version the open joined.
    let kept = files::current_open(&open, Some(&renamed_instance(None, life_id)));
    assert_eq!(kept.version_id, Some(opened));
}

#[test]
fn listing_cursors_resume() {
    let after = names::cursor_of(&ListNext::After("Report.txt".into()));
    let resumed = names::resume_of(after.as_deref());
    assert_eq!(resumed.ok(), Some(ListResume::After("Report.txt".into())));
    assert_eq!(names::cursor_of(&ListNext::End), None);
    assert_eq!(names::resume_of(None).ok(), Some(ListResume::Start));
    // A sealed cursor this process never issued opens nothing.
    assert_eq!(
        names::resume_of(Some("snot-a-position")),
        Err(BackendError::Invalid)
    );
    assert_eq!(names::resume_of(Some("x")), Err(BackendError::Invalid));
}

#[test]
fn ambiguous_spelling_collides() {
    // Two spellings that fold alike leave a third one nothing to open or create.
    let entry = |name: &str| VfsEntry {
        name: name.to_string(),
        kind: HandleKind::File,
        size: 4,
        version_id: None,
        handle_id: None,
        staged: false,
    };
    let alike = || vec![entry("Notes.txt"), entry("NOTES.TXT")];
    let folded = names::pick_child("notes.txt", alike());
    assert_eq!(folded, Err(BackendError::Exists));
    for exact in ["Notes.txt", "NOTES.TXT"] {
        let picked = names::pick_child(exact, alike());
        assert_eq!(picked, Ok(Some(entry(exact))));
    }
    let single = names::pick_child("notes.TXT", vec![entry("Notes.txt")]);
    assert_eq!(single, Ok(Some(entry("Notes.txt"))));
    assert_eq!(names::pick_child("notes.txt", Vec::new()), Ok(None));
}

#[test]
fn view_cursors_resume() {
    let cursors = [
        ViewFrom::After("data/a.csv".into()),
        ViewFrom::Hidden {
            at: "data/b:c".into(),
            pending: None,
        },
        ViewFrom::Hidden {
            at: "data/b".into(),
            pending: Some("data/".into()),
        },
    ];
    for from in cursors {
        let text = jobs::view_cursor(&from);
        assert_eq!(jobs::view_resume(&text), Ok(from));
    }
    assert_eq!(jobs::view_resume("h9:ab"), Err(BackendError::Invalid));
}

#[tokio::test]
async fn exact_key_spelling() {
    let storage = MemoryStorage::open();
    let server = backend(storage.clone());
    let key_id = format!("AK{}", Ulid::generate());
    let access_key = UserAccess::build_access_key(&key_id).expect("an alphanumeric key");
    let mut access = UserAccess {
        access_key: access_key.clone(),
        user_identity: UserId::new(Ulid::generate(), realm()),
        group_id: Ulid::generate(),
        secret: aruna_core::credential_encryption::EncryptedS3Secret::empty(),
        expiry: SystemTime::now() + Duration::from_secs(3600),
        path_restrictions: None,
        issued_by: *node().as_bytes(),
        revoked_at: None,
        session: None,
    };
    access
        .encrypt_secret(&server.credential_key, "secret", [3; 24])
        .expect("the secret seals");
    let row = access.to_bytes().expect("the access encodes");
    write_row(&storage, USER_ACCESS_KEYSPACE, access_key.as_bytes(), row).await;
    let folded = access_key.to_lowercase();
    assert_ne!(folded, access_key);
    // A case-folded alias names no credential at all.
    let alias = server.lookup_secret(&folded).await;
    assert!(matches!(alias, Ok(None)), "{alias:?}");
    let refused = server.admit(&credential(&folded)).await;
    assert_eq!(refused, Err(BackendError::Revoked));
    // The exact spelling reaches owner admission, which needs the realm this store lacks.
    let exact = server.lookup_secret(&access_key).await;
    assert!(matches!(exact, Err(BackendError::Internal(_))), "{exact:?}");
}

#[tokio::test]
async fn job_view_gated() {
    let server = backend(MemoryStorage::open());
    let job = Ulid::generate();
    let share = ShareTarget::JobView(job);
    let user = server.connect_tree(&credential("AKUSER1"), &share).await;
    assert_eq!(user, Err(BackendError::Denied));
    let other = JobId::from_bytes(Ulid::generate().to_bytes());
    let attempt = credential(&format!("ws{other}"));
    let foreign = server.connect_tree(&attempt, &share).await;
    assert_eq!(foreign, Err(BackendError::Denied));
    let scope = Scope {
        credential: credential("AKUSER1"),
        share,
        incarnation: None,
    };
    let lookup = server.lookup(&scope, "input.csv").await;
    assert_eq!(lookup, Err(BackendError::Denied));
}

#[tokio::test]
async fn distributed_bucket_refused() {
    let storage = MemoryStorage::open();
    let server = backend(storage.clone());
    let info = BucketInfo {
        group_id: Ulid::generate(),
        created_at: SystemTime::now(),
        created_by: UserId::new(Ulid::generate(), realm()),
        cors_configuration: None,
        storage_routing: Vec::new(),
        placement_policies: Vec::new(),
        placement_policy_generation: 0,
        compression: Default::default(),
        distribution: Some(DistributionBinding {
            set_id: Ulid::generate(),
            member_id: Ulid::generate(),
            incarnation: 0,
            revision: DistributionRevision::default(),
        }),
    };
    let row = info.to_bytes().expect("the bucket encodes");
    write_row(&storage, S3_BUCKET_KEYSPACE, b"shared", row).await;
    let caller = credential("AKUSER1");
    let shared = ShareTarget::Bucket("shared".into());
    let refused = server.connect_tree(&caller, &shared).await;
    assert_eq!(refused, Err(BackendError::Denied));
    let missing = ShareTarget::Bucket("missing".into());
    let absent = server.connect_tree(&caller, &missing).await;
    assert_eq!(absent, Err(BackendError::NotFound));
}

#[tokio::test]
async fn revocations_reach_subscribers() {
    let server = backend(MemoryStorage::open());
    // Nobody listens yet; the revocation is dropped without failing.
    server.publish_revocation("AKEARLY");
    let mut first = server.revocations();
    let mut second = server.revocation_sender().subscribe();
    server.publish_revocation("AKUSER1");
    let expected = Revocation {
        access_key: "AKUSER1".into(),
    };
    assert_eq!(first.recv().await.ok(), Some(expected.clone()));
    assert_eq!(second.recv().await.ok(), Some(expected));
}

/// Collects every item of a body, reporting failures as their text.
async fn drain(mut body: aruna_core::stream::ByteStream) -> Vec<Result<usize, String>> {
    let mut items = Vec::new();
    while let Some(item) = body.next().await {
        items.push(
            item.map(|chunk| chunk.len())
                .map_err(|error| error.to_string()),
        );
    }
    items
}

async fn read_pending_row(
    storage: &aruna_storage::storage::handle::StorageHandle,
    scope: &BucketScope,
    open_id: Ulid,
) -> Option<PendingCloseRecord> {
    let key = VfsKey::PendingClose(scope.clone(), open_id)
        .to_bytes()
        .expect("pending close key encodes");
    let read = StorageEffect::Read {
        key_space: NFS_STATE_KEYSPACE,
        key: key.as_slice().into(),
        txn_id: None,
    };
    match storage.send_storage_effect(read).await {
        Event::Storage(StorageEvent::ReadResult {
            value: Some(raw), ..
        }) => Some(PendingCloseRecord::from_bytes(raw.as_ref()).expect("pending close decodes")),
        Event::Storage(StorageEvent::ReadResult { value: None, .. }) => None,
        other => panic!("unexpected storage result: {other:?}"),
    }
}

#[tokio::test]
async fn empty_body_ends() {
    let calls = Arc::new(Mutex::new(0usize));
    let seen = calls.clone();
    let body = writes::checked_body(0, move |_, _| {
        *seen.lock() += 1;
        async { Ok::<Bytes, VfsError>(Bytes::new()) }
    });
    assert!(drain(body).await.is_empty());
    assert_eq!(*calls.lock(), 0);
}

#[tokio::test]
async fn body_crosses_chunks() {
    let chunk = usize::try_from(CHUNK_BYTES).expect("a chunk fits in memory");
    let size = 2 * CHUNK_BYTES + 5;
    let requests = Arc::new(Mutex::new(Vec::new()));
    let seen = requests.clone();
    let body = writes::checked_body(size, move |offset, length| {
        seen.lock().push((offset, length));
        let data = vec![(offset / CHUNK_BYTES) as u8; length as usize];
        async move { Ok::<Bytes, VfsError>(Bytes::from(data)) }
    });
    assert_eq!(drain(body).await, vec![Ok(chunk), Ok(chunk), Ok(5)]);
    let full = u32::try_from(CHUNK_BYTES).expect("a chunk length fits");
    let expected = vec![(0, full), (CHUNK_BYTES, full), (2 * CHUNK_BYTES, 5)];
    assert_eq!(*requests.lock(), expected);
}

#[tokio::test]
async fn short_read_fails() {
    let requests = Arc::new(Mutex::new(0usize));
    let seen = requests.clone();
    let body = writes::checked_body(CHUNK_BYTES + 1, move |_, length| {
        *seen.lock() += 1;
        let data = vec![0; length as usize - 1];
        async move { Ok::<Bytes, VfsError>(Bytes::from(data)) }
    });
    let conflict = VfsError::Conflict.to_string();
    assert_eq!(drain(body).await, vec![Err(conflict)]);
    // The reader stops at the first failure and reads nothing after it.
    assert_eq!(*requests.lock(), 1);
}

#[tokio::test]
async fn read_error_propagates() {
    let body = writes::checked_body(CHUNK_BYTES + 3, move |offset, length| {
        let item = match offset {
            0 => Ok(Bytes::from(vec![1; length as usize])),
            _ => Err(VfsError::NotFound),
        };
        async move { item }
    });
    let chunk = usize::try_from(CHUNK_BYTES).expect("a chunk fits in memory");
    let missing = VfsError::NotFound.to_string();
    assert_eq!(drain(body).await, vec![Ok(chunk), Err(missing)]);
}

/// A delete-on-close the file server fails transiently is persisted in `nfs_state` once the SMB
/// handle is gone, retried before an open and kept while the failure remains transient.
#[tokio::test]
async fn pending_delete_retries() {
    let storage = MemoryStorage::open();
    let server = backend(storage.clone());
    let mut open = joined_open(None);
    open.delete_on_close = true;
    let scope = BucketScope::new(open.bucket.clone(), open.incarnation);
    // A node without file servers answers every close as unconfigured, which may pass later.
    let closed = server.close_file(open.clone()).await.into_result();
    assert!(
        matches!(closed, Err(BackendError::Internal(_))),
        "{closed:?}"
    );
    let stored = read_pending_row(&storage, &scope, open.open_id).await;
    assert!(stored.is_some(), "the failed close is durably queued");
    server.queue_pending(open.clone(), None).await.unwrap();
    assert_eq!(
        read_pending_row(&storage, &scope, open.open_id).await,
        stored,
        "one durable row per failed close"
    );

    assert!(!server.drain_pending(&scope).await);
    let retried = read_pending_row(&storage, &scope, open.open_id)
        .await
        .expect("a close that still fails stays persisted");
    assert!(retried.attempts >= 1);
    let other = BucketScope::new("other", open.incarnation);
    assert!(!server.drain_pending(&other).await);
}

/// A retried close keeps going while its own writer still owns unpublished dirty bytes or the
/// failure may pass, and ends on any finished close or a definitive refusal.
#[test]
fn retry_keeps_unpublished() {
    let published = Published {
        version_id: Ulid::from_parts(1, 1),
        life_id: None,
    };
    assert!(!close_retry_done(Ok((CloseOutcome::Pending, true))));
    // A read-only open, a detached instance or a quota-blocked checkpoint leaves the bytes.
    assert!(close_retry_done(Ok((CloseOutcome::Pending, false))));
    assert!(close_retry_done(Ok((CloseOutcome::Closed, true))));
    assert!(close_retry_done(Ok((
        CloseOutcome::Published(published),
        true
    ))));
    let unavailable = VfsError::Unavailable("store offline".into());
    assert!(!close_retry_done(Err(unavailable)));
    assert!(close_retry_done(Err(VfsError::Denied)));
    assert!(close_retry_done(Err(VfsError::NotFound)));
}

/// Only the last writer publishes dirty bytes at close, also over a checkpoint waiting for
/// quota; a read-only open leaves them and any quota retry to their writer.
#[test]
fn reader_skips_publish() {
    let writer = joined_open(None);
    let mut reader = writer.clone();
    reader.write = false;
    let mut summary = renamed_instance(None, Ulid::from_parts(1, 1));
    summary.dirty = true;
    summary.writer_count = 0;
    assert!(!owns_publish(
        reader.write,
        reader.delete_on_close,
        &summary
    ));
    summary.writer_count = 1;
    assert!(owns_publish(writer.write, writer.delete_on_close, &summary));
    summary.writer_count = 2;
    assert!(!owns_publish(
        writer.write,
        writer.delete_on_close,
        &summary
    ));
}

/// A queued close keeps the publication attempt it left until a retry settles it, and the
/// retry settles it first and once, before a later step fails.
#[tokio::test]
async fn publish_retry_tracked() {
    let storage = MemoryStorage::open();
    let server = backend(storage.clone());
    let open = joined_open(None);
    let scope = BucketScope::new(open.bucket.clone(), open.incarnation);
    let attempt = PublishAttempt {
        attempt_id: Ulid::from_parts(5, 5),
        key: open.key.clone(),
        logical_size: 12,
        expected_edit: Some(3),
    };
    server
        .queue_pending(open.clone(), Some(attempt.clone()))
        .await
        .unwrap();
    let entry = read_pending_row(&storage, &scope, open.open_id)
        .await
        .expect("the failed close is queued");
    assert_eq!(entry.prior_publish, Some(attempt.clone()));
    // Another failed close of the same open never replaces the attempt still to settle.
    let other = PublishAttempt {
        attempt_id: Ulid::from_parts(6, 6),
        ..attempt.clone()
    };
    server
        .queue_pending(open.clone(), Some(other))
        .await
        .unwrap();
    let preserved = read_pending_row(&storage, &scope, open.open_id)
        .await
        .expect("the row stays queued");
    assert_eq!(preserved.prior_publish, Some(attempt));

    // Without a receipt the attempt settles as rolled back; the instance lookup after it
    // still fails on a node without file servers, so the close stays queued with prior cleared.
    assert!(!server.drain_pending(&scope).await);
    let settled = read_pending_row(&storage, &scope, open.open_id)
        .await
        .expect("the close stays queued");
    assert_eq!(settled.prior_publish, None);
}

/// A queued close whose publication committed before its sync failed settles the receipt as
/// applied and builds the post-PUT completion of that version under the renamed key.
#[tokio::test]
async fn applied_retry_completes() {
    let storage = MemoryStorage::open();
    let server = backend(storage.clone());
    let open = joined_open(None);
    let scope = BucketScope::new(open.bucket.clone(), open.incarnation);
    let prior = PublishAttempt {
        attempt_id: Ulid::from_parts(7, 7),
        key: "moved.txt".into(),
        logical_size: 12,
        expected_edit: Some(3),
    };
    let version_id = Ulid::from_parts(8, 8);
    let receipt = VfsReceipt {
        attempt_id: prior.attempt_id,
        scope: scope.clone(),
        created_at_ms: 0,
        change: ReceiptChange::FilePublish {
            key: prior.key.clone(),
            version_id,
            life_id: Ulid::from_parts(9, 9),
            handle_id: None,
            stage_id: None,
        },
    };
    let row_key = VfsKey::Receipt(prior.attempt_id).to_bytes();
    let row_key = row_key.expect("the receipt key encodes");
    let row = receipt.to_bytes().expect("the receipt encodes");
    write_row(&storage, NFS_STATE_KEYSPACE, &row_key, row).await;

    server
        .queue_pending(open.clone(), Some(prior.clone()))
        .await
        .unwrap();
    let stored = read_pending_row(&storage, &scope, open.open_id)
        .await
        .expect("the failed close is queued");
    let complete = completion_input((node(), realm()), &stored, &prior, version_id);
    assert_eq!(complete.realm_id, realm());
    assert_eq!(complete.node_id, node());
    assert_eq!(complete.auth, open.auth);
    assert_eq!(complete.group_id, open.info.group_id);
    assert_eq!(complete.bucket, open.bucket);
    assert_eq!(complete.key, prior.key);
    assert_eq!(complete.version_id, version_id);
    assert_eq!(complete.size_bytes, prior.logical_size);

    // The lookup after the settled receipt fails on a node without file servers.
    assert!(!server.drain_pending(&scope).await);
    let updated = read_pending_row(&storage, &scope, open.open_id)
        .await
        .expect("the close stays queued");
    assert_eq!(updated.prior_publish, None);
    let read = StorageEffect::Read {
        key_space: NFS_STATE_KEYSPACE,
        key: row_key.as_slice().into(),
        txn_id: None,
    };
    let left = storage.send_storage_effect(read).await;
    assert!(
        matches!(
            left,
            Event::Storage(StorageEvent::ReadResult { value: None, .. })
        ),
        "the applied receipt is retired: {left:?}"
    );
}

#[tokio::test]
async fn failed_handoff_retains() {
    let (storage, receivers) = aruna_storage::storage::handle::StorageHandle::new();
    drop(receivers);
    let server = backend(storage);
    let open = joined_open(None);
    let scope = Scope {
        credential: Credential {
            access_key: open.access_key.clone(),
            principal: open.owner.user,
        },
        share: crate::backend::ShareTarget::Bucket(open.bucket.clone()),
        incarnation: Some(open.incarnation),
    };
    let handle = server.store(Entry::Bucket(Box::new(open.clone())));
    assert!(server.holds_handle(&scope, handle));
    // Closed storage forces EnqueueCloseOperation to fail so close must retain handle ownership.
    let result = server.close(&scope, handle).await;
    assert!(result.is_err());
    assert!(
        server.holds_handle(&scope, handle),
        "handle ownership stays live when durable handoff fails"
    );
}

#[tokio::test]
async fn teardown_adopts_orphan() {
    let (storage, receivers) = aruna_storage::storage::handle::StorageHandle::new();
    drop(receivers);
    let server = Arc::new(backend(storage));
    let open = joined_open(None);
    let scope = Scope {
        credential: Credential {
            access_key: open.access_key.clone(),
            principal: open.owner.user,
        },
        share: crate::backend::ShareTarget::Bucket(open.bucket.clone()),
        incarnation: Some(open.incarnation),
    };
    let handle = server.store(Entry::Bucket(Box::new(open.clone())));
    // Simulate disconnect teardown: close fails while holding handle, then backend adopts it.
    assert!(server.close(&scope, handle).await.is_err());
    assert!(server.holds_handle(&scope, handle));
    server.adopt_orphan(scope.clone(), handle);
    assert!(server.orphans.lock().contains_key(&handle));
    // Retry keeps the orphan queued while storage stays unavailable.
    assert_eq!(server.retry_orphans().await, 1);
    assert!(server.holds_handle(&scope, handle));

    // When storage is reachable, orphan retry hands off durably and retires the entry.
    let live = Arc::new(backend(MemoryStorage::open()));
    let live_handle = live.store(Entry::Bucket(Box::new(open)));
    live.adopt_orphan(scope.clone(), live_handle);
    assert_eq!(live.retry_orphans().await, 0);
    assert!(!live.holds_handle(&scope, live_handle));
}

async fn seed_bucket(
    storage: &aruna_storage::storage::handle::StorageHandle,
    server: &ArunaSmbBackend,
    bucket: &str,
    incarnation: u128,
    restrictions: Option<Vec<aruna_core::structs::identity::auth::PathRestriction>>,
) -> (UserId, Ulid, Credential) {
    use aruna_core::credential_encryption::EncryptedS3Secret;
    use aruna_core::document::DocumentTarget;
    use aruna_core::keyspaces::{AUTH_KEYSPACE, BUCKET_CREATION_KEYSPACE, GROUP_KEYSPACE};
    use aruna_core::structs::identity::auth::Actor;
    use aruna_core::structs::identity::group::{Group, GroupAuthorizationDocument};
    use aruna_core::structs::identity::realm::{
        RealmAuthorizationDocument, RealmConfigDocument, RealmNodeKind,
    };
    use aruna_core::structs::storage::blob::never_expiry;

    let user = UserId::new(Ulid::from_parts(1, 5), realm());
    let group_id = Ulid::from_parts(4, 1);
    let actor = Actor {
        node_id: node(),
        user_id: user,
        realm_id: realm(),
    };
    let mut config = RealmConfigDocument::new(realm(), Vec::new(), 1);
    config.ensure_node(node(), RealmNodeKind::Management);
    let target = DocumentTarget::RealmConfig { realm_id: realm() };
    write_row(
        storage,
        target.storage_keyspace(),
        target.storage_key().as_ref(),
        config.to_bytes(&actor).expect("config encodes"),
    )
    .await;
    let realm_auth = RealmAuthorizationDocument::default_realm_doc(realm());
    write_row(
        storage,
        AUTH_KEYSPACE,
        realm().as_bytes(),
        realm_auth.to_bytes(&actor).expect("realm auth encodes"),
    )
    .await;
    let group = Group {
        display_name: "team".to_string(),
        group_id,
        realm_id: realm(),
        roles: Default::default(),
        owner: user,
    };
    write_row(
        storage,
        GROUP_KEYSPACE,
        &group_id.to_bytes(),
        group.to_bytes(&actor).expect("group encodes"),
    )
    .await;
    let group_auth = GroupAuthorizationDocument::default_group_doc(user, realm(), group_id);
    write_row(
        storage,
        AUTH_KEYSPACE,
        &group_id.to_bytes(),
        group_auth.to_bytes(&actor).expect("group auth encodes"),
    )
    .await;
    let info = BucketInfo {
        group_id,
        created_at: SystemTime::UNIX_EPOCH,
        created_by: user,
        cors_configuration: None,
        storage_routing: Vec::new(),
        placement_policies: Vec::new(),
        placement_policy_generation: 0,
        compression: Default::default(),
        distribution: None,
    };
    write_row(
        storage,
        S3_BUCKET_KEYSPACE,
        bucket.as_bytes(),
        info.to_bytes().expect("bucket encodes"),
    )
    .await;
    write_row(
        storage,
        BUCKET_CREATION_KEYSPACE,
        bucket.as_bytes(),
        incarnation.to_be_bytes().to_vec(),
    )
    .await;
    let access_key = Ulid::from_parts(9, 1).to_string();
    let mut access = UserAccess {
        access_key: access_key.clone(),
        user_identity: user,
        group_id,
        secret: EncryptedS3Secret::empty(),
        expiry: never_expiry(),
        path_restrictions: restrictions,
        issued_by: *node().as_bytes(),
        revoked_at: None,
        session: None,
    };
    access
        .encrypt_secret(&server.credential_key, "secret", [3u8; 24])
        .expect("secret seals");
    write_row(
        storage,
        USER_ACCESS_KEYSPACE,
        access_key.as_bytes(),
        access.to_bytes().expect("access encodes"),
    )
    .await;
    let caller = Credential {
        access_key,
        principal: user,
    };
    (user, group_id, caller)
}

#[tokio::test]
async fn root_touch_writes() {
    use aruna_core::structs::identity::auth::{PathRestriction, Permission};
    use aruna_core::structs::storage::blob::bucket_permission_path;

    let storage = MemoryStorage::open();
    let server = backend(storage.clone());
    let group_id = Ulid::from_parts(4, 1);
    let root = bucket_permission_path(realm(), group_id, node(), "study");
    let restrictions = Some(vec![PathRestriction {
        pattern: format!("{root}/**"),
        permission: Permission::READ,
    }]);
    let (_, _, caller) = seed_bucket(&storage, &server, "study", 1, restrictions).await;
    let share = ShareTarget::Bucket("study".into());
    let grant = server.connect_tree(&caller, &share).await.expect("connect");
    let scope = Scope {
        credential: caller,
        share,
        incarnation: grant.incarnation,
    };
    let open = OpenRequest {
        path: String::new(),
        disposition: crate::backend::Disposition::Open,
        kind: Some(ObjectKind::Directory),
        granted: crate::access::FILE_READ_ATTRIBUTES,
        share_access: 7,
        delete_on_close: false,
    };
    let handle = server.open(&scope, open).await.expect("open root").handle;
    assert!(server.query_info(&scope, handle).await.is_ok());
    // SET_INFO on the root must require live write admission, not only List.
    let basic = InfoChange::Basic(BasicChange::default());
    assert_eq!(
        server.set_info(&scope, handle, basic).await,
        Err(BackendError::Denied)
    );
    assert_eq!(
        server
            .set_info(&scope, handle, InfoChange::Allocation(0))
            .await,
        Err(BackendError::Denied)
    );
}

#[tokio::test]
async fn revoked_view_hidden() {
    use aruna_core::keyspaces::{AUTH_KEYSPACE, GROUP_KEYSPACE, JOB_KEYSPACE};
    use aruna_core::structs::execution::job::input::{
        CapturedInput, CollisionPolicy, ComputeResources, ExecutionSpec, InputContent, InputMode,
        InputSelection, InputSource, JobPayload,
    };
    use aruna_core::structs::execution::job::local::{
        JobRecord, job_record_key, workspace_credential_id,
    };
    use aruna_core::structs::identity::auth::Actor;
    use aruna_core::structs::identity::group::{Group, GroupAuthorizationDocument};

    let storage = MemoryStorage::open();
    let server = backend(storage.clone());
    let (user, group_id, _) = seed_bucket(&storage, &server, "src", 1, None).await;
    let job_id = JobId::from_bytes([8; 16]);
    let input = InputSelection {
        source: InputSource::S3 {
            bucket: "src".to_string(),
            key: "data.bin".to_string(),
            version_id: None,
        },
        source_node_id: Some(node()),
        dest_key: "data.bin".to_string(),
        mode: InputMode::Mount,
        container_path: Some("/data.bin".to_string()),
        name: None,
        description: None,
    };
    let captured = CapturedInput {
        destination_key: "data.bin".to_string(),
        source_node_id: node(),
        version_id: Ulid::from_parts(2, 2),
        content: InputContent::Blake3([1; 32]),
        bytes: 16,
        policies: Vec::new(),
        source_group_id: group_id,
        public: false,
        link: None,
        source_pin: None,
        served_by: None,
        database: None,
        releases: Vec::new(),
        releases_complete: false,
        grant: None,
    };
    let spec = ExecutionSpec {
        group_id,
        name: None,
        description: None,
        tags: Default::default(),
        image: "img".to_string(),
        entrypoint: None,
        command: Vec::new(),
        workdir: None,
        env: Default::default(),
        resources: ComputeResources::default(),
        executor_constraint: None,
        inputs: vec![input],
        file_outputs: Vec::new(),
        workspace_outputs: Vec::new(),
        output_prefixes: Vec::new(),
        collision_policy: CollisionPolicy::default(),
        backend: None,
        target_node_id: None,
        table_job: None,
    };
    let mut record = JobRecord::new(
        job_id,
        JobPayload::Execution(spec),
        user,
        node(),
        10,
        10,
        None,
    );
    record.captured_inputs.push(captured);
    let job_key = job_record_key(job_id);
    write_row(
        &storage,
        JOB_KEYSPACE,
        job_key.as_ref(),
        record.to_bytes().expect("job encodes"),
    )
    .await;

    let scope = Scope {
        credential: Credential {
            access_key: workspace_credential_id(job_id),
            principal: user,
        },
        share: ShareTarget::JobView(job_id.as_ulid()),
        incarnation: None,
    };
    let open = OpenRequest {
        path: "data.bin".to_string(),
        disposition: crate::backend::Disposition::Open,
        kind: Some(ObjectKind::File),
        granted: crate::access::FILE_READ_DATA,
        share_access: 7,
        delete_on_close: false,
    };
    let handle = server.open(&scope, open).await.expect("open view").handle;
    assert_eq!(
        server.query_info(&scope, handle).await.expect("info").size,
        16
    );
    assert_eq!(
        server.read(&scope, handle, 16, 4).await.expect("eof read"),
        Bytes::new()
    );

    // Revoke the creator's access to `src`: info, EOF read and close reveal nothing.
    let other = UserId::new(Ulid::from_parts(2, 9), realm());
    let actor = Actor {
        node_id: node(),
        user_id: other,
        realm_id: realm(),
    };
    let group = Group {
        display_name: "team".to_string(),
        group_id,
        realm_id: realm(),
        roles: Default::default(),
        owner: other,
    };
    write_row(
        &storage,
        GROUP_KEYSPACE,
        &group_id.to_bytes(),
        group.to_bytes(&actor).expect("group encodes"),
    )
    .await;
    let group_auth = GroupAuthorizationDocument::default_group_doc(other, realm(), group_id);
    write_row(
        &storage,
        AUTH_KEYSPACE,
        &group_id.to_bytes(),
        group_auth.to_bytes(&actor).expect("group auth encodes"),
    )
    .await;
    assert_eq!(
        server.query_info(&scope, handle).await,
        Err(BackendError::NotFound)
    );
    assert_eq!(
        server.read(&scope, handle, 16, 4).await,
        Err(BackendError::NotFound)
    );
    assert_eq!(
        server.close(&scope, handle).await,
        Err(BackendError::NotFound)
    );
}

#[tokio::test]
async fn stale_tree_stays() {
    use aruna_core::keyspaces::BUCKET_CREATION_KEYSPACE;

    let storage = MemoryStorage::open();
    let server = backend(storage.clone());
    let (_, _, caller) = seed_bucket(&storage, &server, "data", 1, None).await;
    let share = ShareTarget::Bucket("data".into());
    let first = server.connect_tree(&caller, &share).await.expect("first");
    assert_eq!(first.incarnation, Some(1));
    let scope_old = Scope {
        credential: caller.clone(),
        share: share.clone(),
        incarnation: first.incarnation,
    };
    let root_req = || OpenRequest {
        path: String::new(),
        disposition: crate::backend::Disposition::Open,
        kind: Some(ObjectKind::Directory),
        granted: crate::access::FILE_READ_ATTRIBUTES,
        share_access: 7,
        delete_on_close: false,
    };
    let old_handle = server
        .open(&scope_old, root_req())
        .await
        .expect("open old")
        .handle;

    // Recreate the bucket with a new incarnation and connect a second tree.
    write_row(
        &storage,
        BUCKET_CREATION_KEYSPACE,
        b"data",
        2u128.to_be_bytes().to_vec(),
    )
    .await;
    let second = server.connect_tree(&caller, &share).await.expect("second");
    assert_eq!(second.incarnation, Some(2));
    let scope_new = Scope {
        credential: caller,
        share,
        incarnation: second.incarnation,
    };
    // The old tree stays pinned to incarnation 1 and fails stale instead of moving to 2.
    assert_eq!(
        server.open(&scope_old, root_req()).await,
        Err(BackendError::NotFound)
    );
    assert_eq!(
        server.query_info(&scope_old, old_handle).await,
        Err(BackendError::NotFound)
    );
    assert_eq!(
        server.query_info(&scope_new, old_handle).await,
        Err(BackendError::Invalid)
    );
    // The new tree serves incarnation 2.
    assert!(server.open(&scope_new, root_req()).await.is_ok());
}

#[tokio::test]
async fn view_case_siblings() {
    use aruna_core::keyspaces::JOB_KEYSPACE;
    use aruna_core::structs::execution::job::input::{
        CapturedInput, CollisionPolicy, ComputeResources, ExecutionSpec, InputContent, InputMode,
        InputSelection, InputSource, JobPayload,
    };
    use aruna_core::structs::execution::job::local::{
        JobRecord, job_record_key, workspace_credential_id,
    };

    let storage = MemoryStorage::open();
    let server = backend(storage.clone());
    let (user, group_id, _) = seed_bucket(&storage, &server, "src", 1, None).await;
    let item = |name: &str, bytes: u64, local: bool| {
        let input = InputSelection {
            source: InputSource::S3 {
                bucket: "src".to_string(),
                key: name.to_string(),
                version_id: None,
            },
            source_node_id: Some(node()),
            dest_key: name.to_string(),
            mode: InputMode::Mount,
            container_path: Some(format!("/{name}")),
            name: None,
            description: None,
        };
        let content = match local {
            true => InputContent::Blake3([1; 32]),
            false => InputContent::Reference {
                etag: None,
                range_bound: true,
            },
        };
        let captured = CapturedInput {
            destination_key: name.to_string(),
            source_node_id: node(),
            version_id: Ulid::from_parts(2, bytes as u128),
            content,
            bytes,
            policies: Vec::new(),
            source_group_id: group_id,
            public: false,
            link: None,
            source_pin: None,
            served_by: None,
            database: None,
            releases: Vec::new(),
            releases_complete: false,
            grant: None,
        };
        (input, captured)
    };
    let save_job = |job_id: JobId, pairs: Vec<(InputSelection, CapturedInput)>| {
        let (inputs, captured): (Vec<_>, Vec<_>) = pairs.into_iter().unzip();
        let spec = ExecutionSpec {
            group_id,
            name: None,
            description: None,
            tags: Default::default(),
            image: "img".to_string(),
            entrypoint: None,
            command: Vec::new(),
            workdir: None,
            env: Default::default(),
            resources: ComputeResources::default(),
            executor_constraint: None,
            inputs,
            file_outputs: Vec::new(),
            workspace_outputs: Vec::new(),
            output_prefixes: Vec::new(),
            collision_policy: CollisionPolicy::default(),
            backend: None,
            target_node_id: None,
            table_job: None,
        };
        let mut record = JobRecord::new(
            job_id,
            JobPayload::Execution(spec),
            user,
            node(),
            10,
            10,
            None,
        );
        record.captured_inputs = captured;
        (job_record_key(job_id), record.to_bytes().expect("encodes"))
    };
    let open_req = |path: &str| OpenRequest {
        path: path.to_string(),
        disposition: crate::backend::Disposition::Open,
        kind: Some(ObjectKind::File),
        granted: crate::access::FILE_READ_DATA,
        share_access: 7,
        delete_on_close: false,
    };

    // A hidden non-local sibling must not block opening the one visible file by folded case.
    let job_hidden = JobId::from_bytes([11; 16]);
    let (key, row) = save_job(
        job_hidden,
        vec![item("Notes.txt", 16, true), item("NOTES.TXT", 32, false)],
    );
    write_row(&storage, JOB_KEYSPACE, key.as_ref(), row).await;
    let scope = Scope {
        credential: Credential {
            access_key: workspace_credential_id(job_hidden),
            principal: user,
        },
        share: ShareTarget::JobView(job_hidden.as_ulid()),
        incarnation: None,
    };
    for wanted in ["Notes.txt", "NOTES.TXT", "notes.txt"] {
        let opened = server.open(&scope, open_req(wanted)).await.expect(wanted);
        assert_eq!(opened.info.size, 16, "{wanted}");
    }

    // Opposite case: two visible siblings open by exact spelling and stay ambiguous folded.
    let job_both = JobId::from_bytes([12; 16]);
    let (key, row) = save_job(
        job_both,
        vec![item("Notes.txt", 16, true), item("NOTES.TXT", 32, true)],
    );
    write_row(&storage, JOB_KEYSPACE, key.as_ref(), row).await;
    let scope = Scope {
        credential: Credential {
            access_key: workspace_credential_id(job_both),
            principal: user,
        },
        share: ShareTarget::JobView(job_both.as_ulid()),
        incarnation: None,
    };
    assert_eq!(
        server
            .open(&scope, open_req("Notes.txt"))
            .await
            .unwrap()
            .info
            .size,
        16
    );
    assert_eq!(
        server
            .open(&scope, open_req("NOTES.TXT"))
            .await
            .unwrap()
            .info
            .size,
        32
    );
    assert_eq!(
        server.open(&scope, open_req("notes.txt")).await,
        Err(BackendError::NotFound)
    );
}
