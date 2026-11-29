//! Envelopes of same-bucket copies: own envelope when unlocked, pending rows when locked.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::*;
use crate::s3::abe_copies::{
    CompleteCopiesError, CompleteCopiesOperation, CopyEnvelopeOperation, CopyOutcome, copy_row,
};
use crate::s3::object::put::abe::located_rows;
use crate::transfer::abe_rekey::{PageEnd, PageScope, RekeyPage};
use aruna_core::calls::CallRun;
use aruna_core::calls::ChildOutcome;
use aruna_core::compute::SecretBytes;
use aruna_core::keyspaces::{
    ABE_EPOCH_KEYSPACE, ABE_PARAMETERS_KEYSPACE, ABE_REKEY_KEYSPACE, BLOB_LOCATIONS_KEYSPACE,
};
use aruna_core::operation::Operation;
use aruna_core::structs::identity::realm::RealmConfigDocument;
use aruna_core::structs::storage::abe::{
    EnvelopeArchive, EnvelopePlan, check_copy, copy_envelope, create_envelope, create_parameters,
};
use aruna_core::structs::storage::encryption::{BucketEncryption, EncryptionMode, public_key_of};
use aruna_core::structs::storage::format::Compression;
use aruna_core::structs::storage::transition::{
    EncryptionTransition, TransitionKind, TransitionTarget,
};
use aruna_ops_identity::abe::KeyError;
use aruna_ops_identity::abe::envelope::EnvelopeOperation;
use aruna_ops_identity::document_repository::GetConfigError;
use aruna_runner::driver::drive;

struct Sealed {
    secret: SecretBytes,
    public: [u8; 32],
    location: BackendLocation,
}

async fn set_epoch(storage: &StorageHandle, location: &BackendLocation, epoch: u64) {
    let key = location.format.bucket_key().unwrap();
    let bucket = key.bucket_id.to_bytes().to_vec();
    put(
        storage,
        ABE_EPOCH_KEYSPACE,
        bucket,
        epoch.to_be_bytes().to_vec(),
    )
    .await;
}

/// Makes `generation` the bucket's active key generation.
async fn set_generation(storage: &StorageHandle, location: &BackendLocation, generation: u64) {
    let settings = BucketEncryption {
        mode: EncryptionMode::VaultLocked,
        bucket_id: Some(location.format.bucket_key().unwrap().bucket_id),
        key_generation: generation,
        ..Default::default()
    };
    let value = settings.to_bytes().unwrap();
    put(
        storage,
        BUCKET_ENCRYPTION_KEYSPACE,
        b"bucket".to_vec(),
        value,
    )
    .await;
}

/// What changes while an envelope is made, before the publishing transaction.
#[derive(Clone, Copy, PartialEq)]
enum Race {
    Off,
    Epoch,
    Generation,
}

/// Admits parameters at epoch 1 and seeds the source version with its complete envelope.
async fn sealed(storage: &StorageHandle) -> (Sealed, Ulid, ObjectEnvelope) {
    let location = sealed_location();
    let key = location.format.bucket_key().unwrap();
    let secret = SecretBytes::new(vec![9; 32]);
    let public = public_key_of(&secret).unwrap();
    let base = input(&location, Ulid::nil());
    let parameters = create_parameters(&secret, base.realm_id, base.node_id, key).unwrap();
    put(
        storage,
        ABE_PARAMETERS_KEYSPACE,
        key.key(),
        parameters.to_bytes().unwrap(),
    )
    .await;
    set_epoch(storage, &location, 1).await;
    set_generation(storage, &location, 1).await;
    let info = BucketInfo {
        group_id: base.group_id,
        created_at: SystemTime::UNIX_EPOCH,
        created_by: UserId::default(),
        cors_configuration: None,
        storage_routing: Vec::new(),
        placement_policies: Vec::new(),
        placement_policy_generation: 0,
        compression: Default::default(),
        distribution: None,
    };
    put(
        storage,
        S3_BUCKET_KEYSPACE,
        b"bucket".to_vec(),
        info.to_bytes().unwrap(),
    )
    .await;
    let source_id = Ulid::generate();
    let version = BlobVersion::pending(
        ArchiveKey::of(&location),
        SystemTime::UNIX_EPOCH,
        UserId::default(),
        None,
    );
    seed(storage, source_id, &version).await;
    let (envelope, _) = create_envelope(
        EnvelopePlan {
            parameters,
            epoch: 1,
            write_id: Ulid::generate(),
            object_key: SOURCE.to_string(),
            bucket_public: public,
        },
        &mut aruna_core::key_seal::SeedRng::new(&[7; 32]),
    )
    .unwrap();
    let source = VersionKey::new("bucket", SOURCE, source_id);
    let rows = (&HashMap::new(), u64::MAX);
    let (writes, _) = located_rows(&envelope, &source, &location, rows).unwrap();
    let write = StorageEffect::BatchWrite {
        writes,
        txn_id: None,
    };
    storage.send_storage_effect(write).await;
    let sealed = Sealed {
        secret,
        public,
        location,
    };
    (sealed, source_id, envelope)
}

/// Runs storage effects on `storage` and answers copy envelopes as an unlocked or locked node.
/// Runs an operation of either kind as the runner's effect machine against storage and a
/// stand-in for the ABE crypto.
async fn run<O: Operation>(
    operation: O,
    storage: &StorageHandle,
    unlocked: Option<&Sealed>,
    race: Race,
) -> Result<O::Output, O::Error> {
    // Each run gets its own entropy, as the runner gives it, so two copies mint distinct ids.
    static RUNS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(7);
    let mut operation = CallRun::new(operation);
    let entropy = RUNS.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    operation.seed(u128::from(entropy));
    let mut effects: Vec<Effect> = operation.start().into_iter().collect();
    while !operation.is_complete() {
        let effect = effects.remove(0);
        let event = match effect {
            Effect::Storage(effect) => storage.send_storage_effect(effect).await,
            Effect::Blob(effect) => match *effect {
                BlobEffect::Abe(effect) => {
                    let AbeEffect::Copy {
                        source,
                        epoch,
                        write_id,
                        object_key,
                    } = *effect
                    else {
                        panic!("unexpected ABE effect")
                    };
                    match (race, unlocked) {
                        (Race::Epoch, Some(sealed)) => {
                            set_epoch(storage, &sealed.location, epoch + 1).await
                        }
                        (Race::Generation, Some(sealed)) => {
                            set_generation(storage, &sealed.location, 2).await
                        }
                        _ => {}
                    }
                    Event::blob(match unlocked {
                        Some(sealed) => {
                            let plan = EnvelopePlan {
                                parameters: source.context.parameters.clone(),
                                epoch,
                                write_id,
                                object_key,
                                bucket_public: sealed.public,
                            };
                            let envelope = copy_envelope(
                                &source,
                                &sealed.secret,
                                plan,
                                &mut aruna_core::key_seal::SeedRng::new(&[7; 32]),
                            )
                            .unwrap();
                            BlobEvent::Abe(Box::new(AbeEvent::Envelope(envelope)))
                        }
                        None => match check_copy(&source, object_key) {
                            Ok(()) => BlobEvent::Error(AbeError::Required.into()),
                            Err(error) => BlobEvent::Error(error.into()),
                        },
                    })
                }
                other => panic!("unexpected blob effect {other:?}"),
            },
            // A read outside the transaction runs as its own child.
            Effect::SubOperation(mut child) => {
                let mut asked: Vec<Effect> = child.start().into_iter().collect();
                while !child.is_complete() {
                    let Effect::Storage(effect) = asked.remove(0) else {
                        panic!("unexpected child effect")
                    };
                    let event = storage.send_storage_effect(effect).await;
                    asked.extend(child.step(event));
                }
                child.finalize()
            }
            Effect::Vfs(_) => Event::Vfs(Box::new(aruna_core::vfs_effects::VfsEvent::Done)),
            effect => panic!("unexpected effect {effect:?}"),
        };
        effects.extend(operation.step(event));
    }
    operation.finalize()
}

fn copy_input(sealed: &Sealed, from: (&str, Ulid), dest: &str) -> SealedCopyInput {
    SealedCopyInput {
        source_key: from.0.to_string(),
        source_version_id: from.1,
        dest_key: dest.to_string(),
        ..input(&sealed.location, from.1)
    }
}

async fn envelope_of(
    storage: &StorageHandle,
    key: &str,
    version_id: Ulid,
) -> Result<(ObjectEnvelope, EnvelopeArchive), AbeError> {
    let operation = EnvelopeOperation::new("bucket".to_string(), key.to_string(), version_id);
    run(operation, storage, None, Race::Off).await
}

/// The pending row of a version, whatever bucket key prefixes it.
async fn pending_row(storage: &StorageHandle, key: &str, version_id: Ulid) -> Option<Vec<u8>> {
    let version = VersionKey::new("bucket", key, version_id)
        .to_bytes()
        .unwrap();
    let event = storage
        .send_storage_effect(StorageEffect::Iter {
            key_space: ABE_COPY_KEYSPACE.to_string(),
            prefix: None,
            start: None,
            limit: 100,
            txn_id: None,
        })
        .await;
    let Event::Storage(StorageEvent::IterResult { values, .. }) = event else {
        panic!("unexpected storage event: {event:?}");
    };
    let mut rows = values
        .into_iter()
        .filter(|(row, _)| row.ends_with(&version));
    rows.next().map(|(_, value)| value.to_vec())
}

async fn complete(
    storage: &StorageHandle,
    key: &str,
    version_id: Ulid,
    unlocked: Option<&Sealed>,
    race: Race,
) -> Result<CopyOutcome, AbeError> {
    let row = pending_row(storage, key, version_id).await.unwrap();
    let pending = PendingCopy::from_bytes(&row).unwrap();
    let version = VersionKey::new("bucket", key, version_id);
    let operation = CopyEnvelopeOperation::new(version, row, pending);
    run(operation, storage, unlocked, race).await
}

/// Materializes `key` on archive `ulid` of the source's backend, as a migration there would.
async fn materialize(storage: &StorageHandle, sealed: &Sealed, key: &str, id: Ulid, ulid: Ulid) {
    let mut location = sealed.location.clone();
    location.ulid = ulid;
    let version_key = VersionKey::new("bucket", key, id).to_bytes().unwrap();
    let row = get(storage, BLOB_VERSIONS_KEYSPACE, version_key.clone()).await;
    let mut version = BlobVersion::from_bytes(&row.unwrap()).unwrap();
    version.state = BlobVersionState::Materialized {
        blob_hash: [7; 32],
        backend: location.backend.clone(),
        encoding: location.format.encoding(),
        source: None,
    };
    let location_key = version.location_key().unwrap().to_bytes();
    put(
        storage,
        BLOB_VERSIONS_KEYSPACE,
        version_key,
        version.to_bytes().unwrap(),
    )
    .await;
    put(
        storage,
        BLOB_LOCATIONS_KEYSPACE,
        location_key,
        location.to_bytes().unwrap(),
    )
    .await;
}

#[tokio::test]
async fn unlocked_copy_envelope() {
    // An unlocked copy gets its own envelope for its own path around the same object key.
    let (_temp, context) = context();
    let storage = &context.storage_handle;
    let (sealed, source_id, source) = sealed(storage).await;
    let copy = copy_input(&sealed, (SOURCE, source_id), "other/copy");
    let result = run(
        SealedCopyOperation::new(copy),
        storage,
        Some(&sealed),
        Race::Off,
    )
    .await
    .unwrap();
    let (envelope, archive) = envelope_of(storage, "other/copy", result.version_id)
        .await
        .unwrap();
    assert_eq!(envelope.context.object_key, "other/copy");
    assert_eq!(envelope.context.public_key, source.context.public_key);
    assert_ne!(envelope.context.write_id, source.context.write_id);
    assert_eq!(envelope.context.epoch, 1);
    assert_eq!(archive.archive, ArchiveKey::of(&sealed.location));
    assert!(
        pending_row(storage, "other/copy", result.version_id)
            .await
            .is_none()
    );
}

#[tokio::test]
async fn copy_restarts_rekey() {
    // An alias inside a re-key prefix restarts the pass, which may have passed its row already.
    let (_temp, context) = context();
    let storage = &context.storage_handle;
    let (sealed, source_id, source) = sealed(storage).await;
    let key = sealed.location.format.bucket_key().unwrap();
    let id = key.bucket_id.to_bytes().to_vec();
    let progress = RekeyProgress {
        prefix: "foo/".into(),
        epoch: 1,
        cursor: b"foo/b".to_vec(),
        rekeyed: 2,
        revision: 0,
    };
    let row = postcard::to_allocvec(&progress).unwrap();
    put(storage, ABE_REKEY_KEYSPACE, id.clone(), row).await;
    // A copy outside the prefix leaves the pass as it is.
    for (dest, rekeyed) in [("bar/copy", 2), ("foo/a", 0)] {
        let copy = copy_input(&sealed, (SOURCE, source_id), dest);
        let operation = SealedCopyOperation::new(copy);
        run(operation, storage, Some(&sealed), Race::Off)
            .await
            .unwrap();
        let row = get(storage, ABE_REKEY_KEYSPACE, id.clone()).await.unwrap();
        let saved: RekeyProgress = postcard::from_bytes(&row).unwrap();
        assert_eq!(
            (saved.cursor.is_empty(), saved.rekeyed),
            (rekeyed == 0, rekeyed)
        );
    }
    // The source outside the prefix keeps its envelope.
    let (kept, _) = envelope_of(storage, SOURCE, source_id).await.unwrap();
    assert_eq!(kept, source);
}

/// Writes one row in its own transaction, as a concurrent copy does.
#[derive(Debug, PartialEq)]
struct RaceWrite(Vec<(String, Key, Value)>);

impl Operation for RaceWrite {
    type Output = ();
    type Error = KeyError;

    fn first(&mut self) -> Result<Next<()>, KeyError> {
        Ok(Next::Call(IoCall::Write(std::mem::take(&mut self.0))))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<()>, KeyError> {
        result.done()?;
        Ok(Next::Done(()))
    }

    fn transaction(&self) -> TransactionMode {
        TransactionMode::Write
    }
}

/// A re-key page whose progress row changes right after the page read it.
#[derive(Debug, PartialEq)]
struct RacedPage {
    page: RekeyPage,
    race: Option<RaceWrite>,
    held: Option<IoCall>,
}

impl Operation for RacedPage {
    type Output = PageEnd;
    type Error = KeyError;

    fn first(&mut self) -> Result<Next<PageEnd>, KeyError> {
        self.page.first()
    }

    fn next(&mut self, result: IoResult) -> Result<Next<PageEnd>, KeyError> {
        if let Some(call) = self.held.take() {
            result.child::<(), KeyError>()??;
            return Ok(Next::Call(call));
        }
        match (self.page.next(result)?, self.race.take()) {
            (Next::Call(call), Some(race)) => {
                self.held = Some(call);
                Ok(Next::Call(IoCall::child(race)))
            }
            (turn, _) => Ok(turn),
        }
    }
}

#[tokio::test]
async fn copy_resets_page() {
    // A copy into foo/ resets the progress row, so the page that read it cannot finish the pass.
    let (_temp, context) = context();
    let storage = &context.storage_handle;
    let (sealed, _, _) = sealed(storage).await;
    let key = sealed.location.format.bucket_key().unwrap();
    let id = key.bucket_id.to_bytes().to_vec();
    let progress = RekeyProgress {
        prefix: "foo/".into(),
        epoch: 1,
        cursor: Vec::new(),
        rekeyed: 0,
        revision: 0,
    };
    let row = postcard::to_allocvec(&progress).unwrap();
    put(storage, ABE_REKEY_KEYSPACE, id.clone(), row.clone()).await;
    let target = TransitionTarget {
        compression: Compression::Off,
        plan: None,
    };
    let unit = EncryptionTransition::new(TransitionKind::Rotate, None, target, 0, 0);
    let scope = PageScope::new("bucket", "foo/", 4, None, SystemTime::UNIX_EPOCH);
    let page = RekeyPage::new(scope, unit, id.clone().into(), progress, row.into());
    let reset = RekeyProgress {
        prefix: "foo/".into(),
        epoch: 1,
        cursor: Vec::new(),
        rekeyed: 7,
        revision: 0,
    };
    let reset = postcard::to_allocvec(&reset).unwrap();
    let written = (
        ABE_REKEY_KEYSPACE.to_string(),
        Key::from(id.clone()),
        Value::from(reset.clone()),
    );
    let raced = RacedPage {
        page,
        race: Some(RaceWrite(vec![written])),
        held: None,
    };
    assert!(drive(raced, &context).await.is_ok());
    let kept = get(storage, ABE_REKEY_KEYSPACE, id).await.unwrap();
    assert_eq!(kept, reset);
}

#[tokio::test]
async fn copy_resets_empty() {
    // A copy into foo/ while the first page runs changes even an empty pass row, so it stays.
    let (_temp, context) = context();
    let storage = &context.storage_handle;
    let (sealed, source_id, _) = sealed(storage).await;
    let id = sealed.location.format.bucket_key().unwrap().bucket_id;
    let id = id.to_bytes().to_vec();
    let progress = RekeyProgress {
        prefix: "foo/".into(),
        epoch: 1,
        cursor: Vec::new(),
        rekeyed: 0,
        revision: 0,
    };
    let row = postcard::to_allocvec(&progress).unwrap();
    put(storage, ABE_REKEY_KEYSPACE, id.clone(), row.clone()).await;
    let copy = copy_input(&sealed, (SOURCE, source_id), "foo/a");
    run(
        SealedCopyOperation::new(copy),
        storage,
        Some(&sealed),
        Race::Off,
    )
    .await
    .unwrap();
    let reset = get(storage, ABE_REKEY_KEYSPACE, id.clone()).await.unwrap();
    let saved: RekeyProgress = postcard::from_bytes(&reset).unwrap();
    assert_eq!(
        (saved.cursor.len(), saved.rekeyed, saved.revision),
        (0, 0, 1)
    );
    // The page read the row before the copy reset it.
    put(storage, ABE_REKEY_KEYSPACE, id.clone(), row.clone()).await;
    let target = TransitionTarget {
        compression: Compression::Off,
        plan: None,
    };
    let unit = EncryptionTransition::new(TransitionKind::Rotate, None, target, 0, 0);
    let scope = PageScope::new("bucket", "foo/", 4, None, SystemTime::UNIX_EPOCH);
    let page = RekeyPage::new(scope, unit, id.clone().into(), progress, row.into());
    let written = (
        ABE_REKEY_KEYSPACE.to_string(),
        Key::from(id.clone()),
        Value::from(reset.clone()),
    );
    let raced = RacedPage {
        page,
        race: Some(RaceWrite(vec![written])),
        held: None,
    };
    assert!(drive(raced, &context).await.is_ok());
    let kept = get(storage, ABE_REKEY_KEYSPACE, id).await;
    assert_eq!(kept, Some(reset));
}

/// A walk over one pending copy row, stopped at the step after its quota read.
async fn copy_walk(
    key: Option<BucketKeyRef>,
) -> (
    CompleteCopiesOperation,
    Result<Next<usize>, CompleteCopiesError>,
) {
    let (_temp, context) = context();
    let storage = &context.storage_handle;
    let (sealed, source_id, _) = sealed(storage).await;
    let copy = copy_input(&sealed, (SOURCE, source_id), "copy");
    let copied = run(SealedCopyOperation::new(copy), storage, None, Race::Off)
        .await
        .unwrap();
    let value = pending_row(storage, "copy", copied.version_id)
        .await
        .unwrap();
    let own = sealed.location.format.bucket_key().unwrap();
    let version = VersionKey::new("bucket", "copy", copied.version_id);
    let row = copy_row(own.bucket_id, &version).unwrap();
    let base = input(&sealed.location, Ulid::nil());
    let origin = (base.realm_id, base.node_id);
    let mut walk = CompleteCopiesOperation::new(key.unwrap_or(own), origin);
    assert!(matches!(walk.first(), Ok(Next::Call(IoCall::Page { .. }))));
    let page = IoResult::Page {
        rows: vec![(row.into(), value.into())],
        next: None,
    };
    let turn = walk.next(page);
    assert!(matches!(turn, Ok(Next::Call(IoCall::Child(_)))));
    let config = Ok::<_, GetConfigError>(RealmConfigDocument::new(origin.0, Vec::new(), 1));
    let turn = walk.next(IoResult::Child(ChildOutcome::new(config)));
    (walk, turn)
}

#[tokio::test]
async fn copy_walk_locks() {
    // A lock in between ends the walk with what it completed.
    let (mut walk, turn) = copy_walk(None).await;
    assert!(matches!(turn, Ok(Next::Call(IoCall::Child(_)))));
    let locked = Ok::<_, AbeError>(CopyOutcome::Locked);
    let turn = walk.next(IoResult::Child(ChildOutcome::new(locked)));
    assert_eq!(turn, Ok(Next::Done(0)));
}

#[tokio::test]
async fn copy_walk_continues() {
    // A copy that fails stays for the next unlock, and the completed count is kept.
    let (mut walk, _) = copy_walk(None).await;
    let failed = Err::<CopyOutcome, _>(AbeError::Parameters);
    let turn = walk.next(IoResult::Child(ChildOutcome::new(failed)));
    assert_eq!(turn, Ok(Next::Done(0)));
    let (mut walk, _) = copy_walk(None).await;
    let done = Ok::<_, AbeError>(CopyOutcome::Completed);
    let turn = walk.next(IoResult::Child(ChildOutcome::new(done)));
    assert_eq!(turn, Ok(Next::Done(1)));
}

#[tokio::test]
async fn copy_walk_skips() {
    // A row of another key generation waits for that key.
    let other = BucketKeyRef::new(Ulid::from_bytes([7; 16]), 9);
    let (_, turn) = copy_walk(Some(other)).await;
    assert_eq!(turn, Ok(Next::Done(0)));
}

#[tokio::test]
async fn locked_copy_pending() {
    // A locked copy is pending; a locked completion keeps it, the next unlock envelopes it.
    let (_temp, context) = context();
    let storage = &context.storage_handle;
    let (sealed, source_id, source) = sealed(storage).await;
    let copy = copy_input(&sealed, (SOURCE, source_id), "copy");
    let result = run(SealedCopyOperation::new(copy), storage, None, Race::Off)
        .await
        .unwrap();
    let version_id = result.version_id;
    assert_eq!(
        envelope_of(storage, "copy", version_id).await,
        Err(AbeError::Pending)
    );
    let outcome = complete(storage, "copy", version_id, None, Race::Off).await;
    assert_eq!(outcome, Ok(CopyOutcome::Locked));
    let outcome = complete(storage, "copy", version_id, Some(&sealed), Race::Off).await;
    assert_eq!(outcome, Ok(CopyOutcome::Completed));
    let (envelope, _) = envelope_of(storage, "copy", version_id).await.unwrap();
    assert_eq!(envelope.context.object_key, "copy");
    assert_eq!(envelope.context.public_key, source.context.public_key);
    assert!(pending_row(storage, "copy", version_id).await.is_none());
}

#[tokio::test]
async fn pending_chain_completes() {
    // A to B to C while locked, A and B deleted: C still carries A's complete envelope.
    let (_temp, context) = context();
    let storage = &context.storage_handle;
    let (sealed, a, source) = sealed(storage).await;
    let copy = copy_input(&sealed, (SOURCE, a), "b");
    let b = run(SealedCopyOperation::new(copy), storage, None, Race::Off)
        .await
        .unwrap()
        .version_id;
    let copy = copy_input(&sealed, ("b", b), "c");
    let c = run(SealedCopyOperation::new(copy), storage, None, Race::Off)
        .await
        .unwrap()
        .version_id;
    let row = PendingCopy::from_bytes(&pending_row(storage, "c", c).await.unwrap()).unwrap();
    assert_eq!(row.source, source);
    let a_key = VersionKey::new("bucket", SOURCE, a).to_bytes().unwrap();
    let b_key = VersionKey::new("bucket", "b", b);
    let b_row = copy_row(source.context.parameters.key.bucket_id, &b_key).unwrap();
    let b_key = b_key.to_bytes().unwrap();
    let id = source.context.write_id.to_bytes().to_vec();
    let deletes = vec![
        (BLOB_VERSIONS_KEYSPACE.to_string(), a_key.clone().into()),
        (ABE_VERSION_KEYSPACE.to_string(), a_key.into()),
        (ABE_ENVELOPE_KEYSPACE.to_string(), id.clone().into()),
        (
            aruna_core::keyspaces::ABE_ARCHIVE_KEYSPACE.to_string(),
            id.into(),
        ),
        (BLOB_VERSIONS_KEYSPACE.to_string(), b_key.into()),
        (ABE_COPY_KEYSPACE.to_string(), b_row.into()),
    ];
    let effect = StorageEffect::BatchDelete {
        deletes,
        txn_id: None,
    };
    storage.send_storage_effect(effect).await;
    let outcome = complete(storage, "c", c, Some(&sealed), Race::Off).await;
    assert_eq!(outcome, Ok(CopyOutcome::Completed));
    let (envelope, _) = envelope_of(storage, "c", c).await.unwrap();
    assert_eq!(envelope.context.object_key, "c");
}

#[tokio::test]
async fn stale_epoch_refused() {
    // A raise between making the envelope and publishing it refuses the copy and the completion.
    let (_temp, context) = context();
    let storage = &context.storage_handle;
    let (sealed, source_id, _) = sealed(storage).await;
    let copy = copy_input(&sealed, (SOURCE, source_id), "copy");
    let refused = run(
        SealedCopyOperation::new(copy),
        storage,
        Some(&sealed),
        Race::Epoch,
    )
    .await;
    assert_eq!(
        refused,
        Err(SealedCopyError::Blob(BlobError::Abe(AbeError::Epoch)))
    );
    let head = BlobHeadKey::new("bucket", "copy").to_bytes().unwrap();
    assert!(get(storage, BLOB_HEAD_KEYSPACE, head).await.is_none());
    let copy = copy_input(&sealed, (SOURCE, source_id), "copy");
    let version_id = run(SealedCopyOperation::new(copy), storage, None, Race::Off)
        .await
        .unwrap()
        .version_id;
    // Completion reads the epoch in its transaction, so the rotation is a lost conflict.
    let outcome = complete(storage, "copy", version_id, Some(&sealed), Race::Epoch).await;
    assert_eq!(outcome, Err(AbeError::Unavailable));
    assert!(pending_row(storage, "copy", version_id).await.is_some());
}

#[tokio::test]
async fn stale_generation_refused() {
    // A rotation between making the envelope and publishing it refuses copy and completion.
    let (_temp, context) = context();
    let storage = &context.storage_handle;
    let (sealed, source_id, _) = sealed(storage).await;
    let copy = copy_input(&sealed, (SOURCE, source_id), "copy");
    let race = Race::Generation;
    let refused = run(SealedCopyOperation::new(copy), storage, Some(&sealed), race).await;
    assert_eq!(
        refused,
        Err(SealedCopyError::Blob(BlobError::Abe(AbeError::Parameters)))
    );
    let head = BlobHeadKey::new("bucket", "copy").to_bytes().unwrap();
    assert!(get(storage, BLOB_HEAD_KEYSPACE, head).await.is_none());
    set_generation(storage, &sealed.location, 1).await;
    let copy = copy_input(&sealed, (SOURCE, source_id), "copy");
    let version_id = run(SealedCopyOperation::new(copy), storage, None, Race::Off)
        .await
        .unwrap()
        .version_id;
    let outcome = complete(storage, "copy", version_id, Some(&sealed), race).await;
    assert_eq!(outcome, Err(AbeError::Unavailable));
    assert!(pending_row(storage, "copy", version_id).await.is_some());
}

#[tokio::test]
async fn changed_archive_refused() {
    // A pending copy whose version moved to another archive on the same backend stays pending.
    let (_temp, context) = context();
    let storage = &context.storage_handle;
    let (sealed, source_id, _) = sealed(storage).await;
    let copy = copy_input(&sealed, (SOURCE, source_id), "copy");
    let version_id = run(SealedCopyOperation::new(copy), storage, None, Race::Off)
        .await
        .unwrap()
        .version_id;
    materialize(storage, &sealed, "copy", version_id, Ulid::generate()).await;
    let outcome = complete(storage, "copy", version_id, Some(&sealed), Race::Off).await;
    assert_eq!(outcome, Err(AbeError::Context));
    assert!(pending_row(storage, "copy", version_id).await.is_some());
    materialize(storage, &sealed, "copy", version_id, sealed.location.ulid).await;
    let outcome = complete(storage, "copy", version_id, Some(&sealed), Race::Off).await;
    assert_eq!(outcome, Ok(CopyOutcome::Completed));
    let (_, archive) = envelope_of(storage, "copy", version_id).await.unwrap();
    assert_eq!(archive.archive, ArchiveKey::of(&sealed.location));
}

async fn group_bytes(storage: &StorageHandle, sealed: &Sealed) -> u64 {
    use aruna_core::keyspaces::USAGE_STATS_KEYSPACE;
    use aruna_core::structs::storage::usage::{UsageCounters, usage_group_key};
    let key = usage_group_key(input(&sealed.location, Ulid::nil()).group_id);
    let value = get(storage, USAGE_STATS_KEYSPACE, key).await;
    value.map_or(0, |value| {
        UsageCounters::from_bytes(&value).unwrap().logical_bytes
    })
}

/// The group's logical bytes after a full recount from the stored rows.
async fn recounted_bytes(context: &DriverContext, sealed: &Sealed) -> u64 {
    use crate::s3::usage_rebuild::RebuildStatsOperation;
    aruna_runner::driver::drive(RebuildStatsOperation::new(), context)
        .await
        .unwrap();
    group_bytes(&context.storage_handle, sealed).await
}

#[tokio::test]
async fn pending_charge_replaced() {
    // A pending copy is charged its row; completion swaps that charge for the envelope's.
    let (_temp, context) = context();
    let storage = &context.storage_handle;
    let (sealed, source_id, _) = sealed(storage).await;
    // The source rows are seeded by hand: the recount needs the archive's location row for
    // its size, and its first result is the baseline for the rows seeded without a charge.
    let archive = ArchiveKey::of(&sealed.location).to_bytes();
    let location = sealed.location.to_bytes().unwrap();
    let pending_keyspace = aruna_core::keyspaces::PENDING_LOCATION_KEYSPACE;
    put(storage, pending_keyspace, archive.to_vec(), location).await;
    let base = recounted_bytes(&context, &sealed).await;
    let copy = copy_input(&sealed, (SOURCE, source_id), "copy");
    let version_id = run(SealedCopyOperation::new(copy), storage, None, Race::Off)
        .await
        .unwrap()
        .version_id;
    let row = pending_row(storage, "copy", version_id).await.unwrap();
    let pending = base + 50 + row.len() as u64;
    assert_eq!(group_bytes(storage, &sealed).await, pending);
    assert_eq!(recounted_bytes(&context, &sealed).await, pending);
    let outcome = complete(storage, "copy", version_id, Some(&sealed), Race::Off).await;
    assert_eq!(outcome, Ok(CopyOutcome::Completed));
    let (envelope, _) = envelope_of(storage, "copy", version_id).await.unwrap();
    let id = envelope.context.write_id.to_bytes().to_vec();
    let bytes = get(storage, ABE_ENVELOPE_KEYSPACE, id.clone())
        .await
        .unwrap();
    let archive_keyspace = aruna_core::keyspaces::ABE_ARCHIVE_KEYSPACE;
    let archive = get(storage, archive_keyspace, id).await.unwrap();
    let charge = aruna_core::structs::storage::abe::envelope_charge(&bytes, &archive);
    assert_eq!(group_bytes(storage, &sealed).await, base + 50 + charge);
    assert_eq!(recounted_bytes(&context, &sealed).await, base + 50 + charge);
}

#[tokio::test]
async fn completion_quota_gated() {
    // A completion that outgrows its pending row must fit the quota, exactly at the ceiling.
    use aruna_core::structs::identity::realm::QuotaConfig;
    let (_temp, context) = context();
    let storage = &context.storage_handle;
    let (sealed, source_id, _) = sealed(storage).await;
    // Many prefixes make the copy's envelope larger than its pending row.
    let dest = "a/".repeat(59);
    let mut ids = Vec::new();
    for _ in 0..2 {
        let copy = copy_input(&sealed, (SOURCE, source_id), &dest);
        let copied = run(SealedCopyOperation::new(copy), storage, None, Race::Off).await;
        ids.push(copied.unwrap().version_id);
    }
    // The first, unlimited completion measures the replacement delta of the same-sized second.
    let before = group_bytes(storage, &sealed).await;
    let outcome = complete(storage, &dest, ids[0], Some(&sealed), Race::Off).await;
    assert_eq!(outcome, Ok(CopyOutcome::Completed));
    let used = group_bytes(storage, &sealed).await;
    let added = used - before;
    assert!(added > 0);
    let base = input(&sealed.location, Ulid::nil());
    for ceiling in [used + added - 1, used + added] {
        let row = pending_row(storage, &dest, ids[1]).await.unwrap();
        let pending = PendingCopy::from_bytes(&row).unwrap();
        let quota = QuotaConfig {
            default_quota_bytes: Some(ceiling),
            grace_factor_percent: 100,
            ..QuotaConfig::default()
        };
        let version = VersionKey::new("bucket", &dest, ids[1]);
        let operation = CopyEnvelopeOperation::new(version, row, pending).with_quota(
            quota,
            base.realm_id,
            base.node_id,
        );
        let outcome = run(operation, storage, Some(&sealed), Race::Off).await;
        let fits = ceiling == used + added;
        let expected = if fits {
            Ok(CopyOutcome::Completed)
        } else {
            Err(AbeError::Limit)
        };
        assert_eq!(outcome, expected);
        assert_eq!(pending_row(storage, &dest, ids[1]).await.is_none(), fits);
        let charged = if fits { ceiling } else { used };
        assert_eq!(group_bytes(storage, &sealed).await, charged);
    }
}

#[tokio::test]
async fn quota_counts_envelope() {
    // The quota gate sees the pending charge too, at the boundary and for an empty object.
    let (_temp, context) = context();
    let storage = &context.storage_handle;
    let (sealed, source_id, _) = sealed(storage).await;
    let copy = copy_input(&sealed, (SOURCE, source_id), "a");
    run(SealedCopyOperation::new(copy), storage, None, Race::Off)
        .await
        .unwrap();
    let used = group_bytes(storage, &sealed).await;
    let limited = |dest: &str, size: u64, ceiling: u64| SealedCopyInput {
        size,
        quota_ceiling: Some(ceiling),
        ..copy_input(&sealed, (SOURCE, source_id), dest)
    };
    let refused = run(
        SealedCopyOperation::new(limited("b", 50, 2 * used - 1)),
        storage,
        None,
        Race::Off,
    )
    .await;
    assert!(matches!(
        refused,
        Err(SealedCopyError::QuotaExceeded { .. })
    ));
    let empty = SealedCopyOperation::new(limited("b", 0, used));
    let refused = run(empty, storage, None, Race::Off).await;
    assert!(matches!(
        refused,
        Err(SealedCopyError::QuotaExceeded { .. })
    ));
    let fits = SealedCopyOperation::new(limited("b", 50, 2 * used));
    run(fits, storage, None, Race::Off).await.unwrap();
    assert_eq!(group_bytes(storage, &sealed).await, 2 * used);
}

#[tokio::test]
async fn locked_unrepresentable_refused() {
    // A locked copy to a path no envelope can describe is refused, not left pending.
    let (_temp, context) = context();
    let storage = &context.storage_handle;
    let (sealed, source_id, source) = sealed(storage).await;
    // Too many prefixes, then 64 attributes whose ciphertext exceeds the byte limit.
    let long = "a".repeat(906) + &"/a".repeat(59);
    // Fits at the source's epoch 1, but no longer at the bucket's current epoch 128.
    let wide = "a".repeat(820) + &"/a".repeat(59) + &"a".repeat(15);
    let plan = EnvelopePlan {
        parameters: source.context.parameters,
        epoch: 1,
        write_id: Ulid::generate(),
        object_key: wide.clone(),
        bucket_public: sealed.public,
    };
    create_envelope(plan, &mut aruna_core::key_seal::SeedRng::new(&[7; 32])).unwrap();
    set_epoch(storage, &sealed.location, 128).await;
    for (dest, error) in [
        ("a/".repeat(60), AbeError::Limit),
        (long, AbeError::Crypto),
        (wide, AbeError::Limit),
    ] {
        let copy = copy_input(&sealed, (SOURCE, source_id), &dest);
        let refused = run(SealedCopyOperation::new(copy), storage, None, Race::Off).await;
        assert_eq!(refused, Err(SealedCopyError::Blob(BlobError::Abe(error))));
        let head = BlobHeadKey::new("bucket", &dest).to_bytes().unwrap();
        assert!(get(storage, BLOB_HEAD_KEYSPACE, head).await.is_none());
    }
    for key_space in [ABE_COPY_KEYSPACE, BLOB_VERSIONS_KEYSPACE] {
        let event = storage
            .send_storage_effect(StorageEffect::Iter {
                key_space: key_space.to_string(),
                prefix: None,
                start: None,
                limit: 100,
                txn_id: None,
            })
            .await;
        let Event::Storage(StorageEvent::IterResult { values, .. }) = event else {
            panic!("unexpected storage event: {event:?}");
        };
        // Only the source version remains.
        assert_eq!(
            values.len(),
            usize::from(key_space == BLOB_VERSIONS_KEYSPACE)
        );
    }
}
