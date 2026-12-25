//! Tests access key creation: audits, stale replacement, collisions, index and restriction limits.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::*;
use crate::s3::access::index::owner_key;
use aruna_core::effects::{Effect, NetEffect};
use aruna_core::events::{Event, NetEvent};
use aruna_core::keyspaces::{
    ABE_GRANT_KEYSPACE, ABE_REQUEST_KEYSPACE, ADMIN_AUDIT_KEYSPACE, GROUP_DELETE_KEYSPACE,
    TOKEN_GRANT_KEYSPACE,
};
use aruna_core::structs::storage::abe_access::token_prefix;
use ulid::Ulid;

/// The fixed secret a test answers the draw with.
fn drawn() -> IoResult {
    let secret = Secret::new("a".repeat(ACCESS_SECRET_LEN));
    IoResult::Event(Box::new(Event::Net(NetEvent::SecretDrawn(secret))))
}

fn owner_read(value: Option<Value>) -> IoResult {
    IoResult::Values(vec![value, None])
}

fn test_issuer() -> [u8; 32] {
    *iroh::SecretKey::from_bytes(&[9u8; 32]).public().as_bytes()
}

fn test_key() -> CredentialEncryptionKey {
    CredentialEncryptionKey::derive(&[9u8; 32])
}

/// A fixed far-future expiry, so an "active" fixture never depends on the
/// wall clock that the production decision reads.
fn active_expiry() -> SystemTime {
    SystemTime::UNIX_EPOCH + Duration::from_secs(4_000_000_000)
}

fn make_config(user_identity: UserId, group_id: GroupId) -> CreateUserConfig {
    CreateUserConfig {
        user_identity,
        group_id,
        expiry: active_expiry(),
        path_restrictions: None,
        issued_by: test_issuer(),
        session: None,
    }
}

fn stored(access_key: &str, user_identity: UserId, expiry: SystemTime) -> Value {
    let access = UserAccess {
        access_key: access_key.to_string(),
        user_identity,
        group_id: Ulid::from_parts(5, 5),
        secret: EncryptedS3Secret::empty(),
        expiry,
        path_restrictions: None,
        issued_by: test_issuer(),
        revoked_at: None,
        session: None,
    };
    access.to_bytes().unwrap().into()
}

fn index_of(keys: &[&str]) -> Value {
    let keys = keys.iter().map(|key| key.to_string()).collect();
    encode_index(&keys).unwrap()
}

/// The operation for key `newkey` of `user`, waiting for its credential reads.
fn with_index(user: UserId, index: &[&str]) -> CreateUserOperation {
    let config = make_config(user, Ulid::from_parts(3, 3));
    let key = "newkey".to_string();
    let mut op = CreateUserOperation::new_with_key(config, key, test_key());
    op.first().unwrap();
    op.next(drawn()).unwrap();
    op.next(owner_read(Some(index_of(index)))).unwrap();
    op
}

fn writes_of(turn: CreateTurn) -> Vec<(&'static str, Key, Value)> {
    match turn {
        Ok(Next::Call(IoCall::Write(writes))) => writes,
        other => panic!("expected the credential writes, got {:?}", other.is_ok()),
    }
}

fn error_of(turn: CreateTurn) -> CreateUserError {
    match turn {
        Err(error) => error,
        Ok(_) => panic!("the credential was created"),
    }
}

#[test]
fn creates_user_access() {
    let user_identity = UserId::default();
    let group_id = Ulid::from_parts(1, 1);
    let mut op = CreateUserOperation::new(make_config(user_identity, group_id), test_key());
    assert_eq!(op.transaction(), TransactionMode::Write);

    // The secret is drawn first, then the owner index is read with the group's fence.
    let Ok(Next::Call(IoCall::Effect(draw))) = op.first() else {
        panic!("expected the secret draw");
    };
    assert_eq!(*draw, Effect::Net(NetEffect::DrawSecret(ACCESS_SECRET_LEN)));
    let Ok(Next::Call(IoCall::Read(reads))) = op.next(drawn()) else {
        panic!("expected the owner index read");
    };
    assert_eq!(reads[0].0, ACCESS_OWNER_KEYSPACE);
    assert_eq!(reads[0].1, owner_key(user_identity));
    assert_eq!(reads[1].0, GROUP_DELETE_KEYSPACE);

    let access = op.access.as_ref().unwrap();
    assert_eq!(access.user_identity, user_identity);
    assert_eq!(access.group_id, group_id);
    assert_eq!(access.open_secret(&test_key()).unwrap(), "a".repeat(30));
    assert_eq!(access.path_restrictions, None);
    assert_eq!(access.issued_by, test_issuer());
    assert_eq!(access.revoked_at, None);

    // An empty index still probes the fresh key for a collision in the transaction.
    let access_key = access.access_key.clone();
    let Ok(Next::Call(IoCall::Read(reads))) = op.next(owner_read(None)) else {
        panic!("expected the collision probe");
    };
    assert_eq!(reads[0].1.as_ref(), access_key.as_bytes());
    writes_of(op.next(IoResult::Values(vec![None])));
    let Ok(Next::Done((access_key, plaintext, returned))) = op.next(IoResult::Done) else {
        panic!("the written credential is returned");
    };
    assert_eq!(returned.user_identity, user_identity);
    assert_eq!(returned.group_id, group_id);
    assert_eq!(returned.access_key, access_key);
    // The one-time plaintext opens the stored ciphertext on the issuing key.
    assert_eq!(
        returned.open_secret(&test_key()).unwrap(),
        plaintext.expose()
    );
}

#[test]
fn issuer_is_audited() {
    let realm_id = RealmId::from_bytes([1; 32]);
    let (owner, admin) = (
        UserId::new(Ulid::from_parts(1, 1), realm_id),
        UserId::default(),
    );
    let group_id = Ulid::from_parts(1, 2);
    let written = |mut op: CreateUserOperation| {
        op.first().unwrap();
        op.next(drawn()).unwrap();
        op.next(owner_read(None)).unwrap();
        let access_key = op.access.as_ref().unwrap().access_key.clone();
        (access_key, writes_of(op.next(IoResult::Values(vec![None]))))
    };
    let plain = CreateUserOperation::new(make_config(owner, group_id), test_key());
    let (_, writes) = written(plain);
    assert!(
        writes
            .iter()
            .all(|(space, _, _)| *space != ADMIN_AUDIT_KEYSPACE)
    );

    let issued =
        CreateUserOperation::new(make_config(owner, group_id), test_key()).with_issuer(admin);
    let (access_key, writes) = written(issued);
    let audit: Vec<_> = writes
        .iter()
        .filter(|(space, _, _)| *space == ADMIN_AUDIT_KEYSPACE)
        .collect();
    assert_eq!(audit.len(), 2, "one realm row and one group row");
    let record = AdminAuditRecord::from_bytes(&audit[1].2).unwrap();
    assert_eq!(record.action, AdminAuditAction::ServiceCredentialIssued);
    assert_eq!((record.actor, record.target), (admin, owner));
    assert_eq!(record.group_id, Some(group_id));
    assert_eq!(record.session_id, Some(access_key));
}

#[test]
fn replaces_stale() {
    let user = UserId::default();
    let stale_key = "newkey";
    let mut op = with_index(user, &[stale_key]);
    let record = stored(stale_key, user, SystemTime::UNIX_EPOCH);
    let turn = op.next(IoResult::Values(vec![Some(record)]));
    let Ok(Next::Call(IoCall::Delete(deletes))) = turn else {
        panic!("expected the stale credential delete");
    };
    assert_eq!(deletes.len(), 1);
    // The stale credential's token grants go in the same transaction: one full page, then
    // the rest after its cursor.
    let Ok(Next::Call(IoCall::Page {
        space,
        prefix,
        after: None,
        ..
    })) = op.next(IoResult::Done)
    else {
        panic!("expected the token index scan");
    };
    assert_eq!(space, TOKEN_GRANT_KEYSPACE);
    assert_eq!(prefix.as_ref(), token_prefix(stale_key).as_slice());
    let request = |bucket: u8| vec![bucket; 80];
    let row = |bucket: u8| [token_prefix(stale_key), request(bucket)].concat();
    let page = |bucket: u8, next: bool| {
        let key = Key::from(row(bucket));
        IoResult::Page {
            rows: vec![(key.clone(), Value::from(Vec::new()))],
            next: next.then_some(key),
        }
    };
    let Ok(Next::Call(IoCall::Delete(deletes))) = op.next(page(1, true)) else {
        panic!("expected the token deletes");
    };
    let deleted: Vec<_> = deletes
        .iter()
        .map(|(space, key)| (*space, key.to_vec()))
        .collect();
    assert_eq!(
        *deleted,
        [
            (ABE_REQUEST_KEYSPACE, request(1)),
            (ABE_GRANT_KEYSPACE, request(1)),
            (TOKEN_GRANT_KEYSPACE, row(1)),
        ]
    );
    let turn = op.next(IoResult::Done);
    assert!(matches!(
        turn,
        Ok(Next::Call(IoCall::Page { after: Some(after), .. }))
            if after.as_ref() == row(1).as_slice()
    ));
    op.next(page(2, false)).unwrap();
    writes_of(op.next(IoResult::Done));
}

#[test]
fn rejects_active_collision() {
    let user = UserId::default();
    let mut op = with_index(user, &["newkey"]);
    let record = stored("newkey", user, active_expiry());
    assert_eq!(
        error_of(op.next(IoResult::Values(vec![Some(record)]))),
        CreateUserError::IndexInconsistent
    );
}

#[test]
fn rejects_taken_key() {
    // A fresh key whose record already exists is outside the owner index.
    let user = UserId::default();
    let mut op = with_index(user, &[]);
    let record = stored("newkey", UserId::default(), active_expiry());
    assert_eq!(
        error_of(op.next(IoResult::Values(vec![Some(record)]))),
        CreateUserError::IndexInconsistent
    );
}

#[test]
fn rejects_foreign_record() {
    let realm_id = RealmId::from_bytes([1; 32]);
    let other = UserId::new(Ulid::from_parts(8, 8), realm_id);
    let mut op = with_index(UserId::default(), &["old"]);
    let record = stored("old", other, active_expiry());
    let read = IoResult::Values(vec![Some(record), None]);
    assert_eq!(error_of(op.next(read)), CreateUserError::IndexInconsistent);
}

#[test]
fn rejects_full_index() {
    let user = UserId::default();
    let keys: Vec<String> = (0..MAX_ACTIVE_CREDENTIALS)
        .map(|index| format!("key{index}"))
        .collect();
    let names: Vec<&str> = keys.iter().map(String::as_str).collect();
    let mut op = with_index(user, &names);
    let sorted: BTreeSet<&str> = names.iter().copied().collect();
    let mut read: Vec<_> = (sorted.iter())
        .map(|key| Some(stored(key, user, active_expiry())))
        .collect();
    read.push(None);
    assert_eq!(
        error_of(op.next(IoResult::Values(read))),
        CreateUserError::LimitReached
    );
}

#[test]
fn rejects_oversized_restrictions() {
    // Over the cap the operation fails before any storage call.
    use aruna_core::permission_path::MAX_TOKEN_RESTRICTIONS;
    use aruna_core::structs::identity::auth::Permission;
    let restrictions = (0..=MAX_TOKEN_RESTRICTIONS)
        .map(|index| PathRestriction {
            pattern: format!("/r/{index}/**"),
            permission: Permission::READ,
        })
        .collect::<Vec<_>>();
    let mut config = make_config(UserId::default(), Ulid::from_parts(12, 12));
    config.path_restrictions = Some(restrictions);
    let mut op = CreateUserOperation::new(config, test_key());
    assert!(matches!(
        error_of(op.first()),
        CreateUserError::RestrictionLimit(_)
    ));
}

#[test]
fn rejects_wrong_answer() {
    let config = make_config(UserId::default(), Ulid::from_parts(13, 13));
    let mut op = CreateUserOperation::new(config, test_key());
    op.first().unwrap();
    op.next(drawn()).unwrap();
    assert!(matches!(
        error_of(op.next(IoResult::Done)),
        CreateUserError::StorageError(_)
    ));
}

mod tokens {
    use super::*;
    use aruna_core::structs::storage::encryption::EncryptionMode;

    const BUCKET_ID: Ulid = Ulid::from_bytes([4; 16]);

    fn user(seed: u8) -> UserId {
        UserId::new(Ulid::from_bytes([seed; 16]), RealmId::from_bytes([1; 32]))
    }

    fn info() -> BucketInfo {
        aruna_test_harness::s3::bucket_info(Ulid::from_bytes([3; 16]), user(1))
    }

    fn sealed() -> BucketEncryption {
        BucketEncryption {
            mode: EncryptionMode::VaultLocked,
            bucket_id: Some(BUCKET_ID),
            key_generation: 2,
            ..Default::default()
        }
    }

    fn rows(read: Vec<Option<Vec<u8>>>) -> IoResult {
        IoResult::Values(read.into_iter().map(|row| row.map(Value::from)).collect())
    }

    /// Runs a token credential of `caller` for bucket `sealed` up to its bucket read.
    fn started(caller: UserId) -> CreateUserOperation {
        let node = iroh::SecretKey::from_bytes(&[2; 32]).public();
        let config = make_config(caller, Ulid::from_bytes([3; 16]));
        let buckets = vec!["sealed".to_string()];
        let mut operation = CreateUserOperation::new(config, test_key()).with_tokens(
            buckets,
            (caller.realm_id, node),
            9,
        );
        operation.first().unwrap();
        operation.next(drawn()).unwrap();
        operation.next(owner_read(None)).unwrap();
        let turn = operation.next(IoResult::Values(vec![None]));
        let Ok(Next::Call(IoCall::Read(reads))) = turn else {
            panic!("expected the bucket read");
        };
        let spaces: Vec<_> = reads.iter().map(|(space, _)| *space).collect();
        assert_eq!(spaces, [S3_BUCKET_KEYSPACE, BUCKET_ENCRYPTION_KEYSPACE]);
        operation
    }

    #[test]
    fn token_bucket_audited() {
        // Any caller may name an encrypted bucket, locked or not; key holders issue later.
        let mut operation = started(user(2));
        let writes = writes_of(operation.next(rows(vec![
            Some(info().to_bytes().unwrap()),
            Some(sealed().to_bytes().unwrap()),
        ])));
        let spaces: Vec<_> = writes.iter().map(|(space, _, _)| *space).collect();
        assert_eq!(
            spaces,
            [
                USER_ACCESS_KEYSPACE,
                ACCESS_OWNER_KEYSPACE,
                aruna_core::keyspaces::BUCKET_AUDIT_KEYSPACE,
            ]
        );
        let audit = BucketAuditRecord::from_bytes(&writes[2].2).unwrap();
        assert_eq!(
            (audit.action, audit.actor, audit.bucket_id, audit.generation),
            (AuditAction::TokenCreated, Some(user(2)), BUCKET_ID, Some(2))
        );
    }

    #[test]
    fn unusable_buckets_refused() {
        let mut operation = started(user(1));
        assert_eq!(
            error_of(operation.next(rows(vec![None, None]))),
            CreateUserError::NoSuchBucket("sealed".to_string())
        );

        let mut operation = started(user(1));
        let plain = rows(vec![Some(info().to_bytes().unwrap()), None]);
        assert_eq!(
            error_of(operation.next(plain)),
            CreateUserError::NotEncrypted("sealed".to_string())
        );

        // A bucket of another group gets no token keys from this credential.
        let mut operation = started(user(1));
        let other = BucketInfo {
            group_id: Ulid::from_bytes([4; 16]),
            ..info()
        };
        let foreign = rows(vec![
            Some(other.to_bytes().unwrap()),
            Some(sealed().to_bytes().unwrap()),
        ]);
        assert_eq!(
            error_of(operation.next(foreign)),
            CreateUserError::OtherGroup("sealed".to_string())
        );
    }
}
