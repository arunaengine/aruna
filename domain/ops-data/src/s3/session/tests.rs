//! Tests S3 session index bounds, owner keys, refresh boundaries, purges and eviction.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::create::{CreateS3Config, CreateS3Operation};
use super::get::GetS3Operation;
use super::purge::PurgeSessionsOperation;
use super::refresh::{RefreshS3Config, RefreshS3Operation};
use super::touch::{TouchS3Config, TouchS3Operation};
use super::*;
use crate::s3::access::create::{CreateUserConfig, CreateUserOperation};
use crate::s3::access::list::{ListUserInput, ListUserOperation};
use aruna_core::effects::StorageEffect;
use aruna_core::events::{Event, StorageEvent};
use aruna_core::keyspaces::{SESSION_EXPIRY_KEYSPACE, SESSION_OWNER_KEYSPACE};
use aruna_core::structs::identity::auth::SessionKind;
use aruna_core::structs::identity::realm::RealmId;
use aruna_core::structs::identity::s3_session::SESSION_MAX_TTL;
use aruna_runner::driver::{DriverContext, drive};
use aruna_storage::storage::memory::MemoryStorage;
use std::time::Duration;
use tempfile::TempDir;
use ulid::Ulid;

fn test_context() -> (TempDir, DriverContext) {
    let directory = tempfile::tempdir().unwrap();
    let storage = MemoryStorage::open();
    (
        directory,
        DriverContext {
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
        },
    )
}

fn session_config(
    user_identity: UserId,
    group_id: GroupId,
    now: SystemTime,
    expiry: SystemTime,
    issued_by: [u8; 32],
) -> CreateS3Config {
    CreateS3Config {
        user_identity,
        group_id,
        now,
        expiry,
        path_restrictions: None,
        issued_by,
        session: None,
    }
}

async fn owner_index(context: &DriverContext, user: UserId, group: GroupId) -> BTreeSet<String> {
    let event = context
        .storage_handle
        .send_storage_effect(StorageEffect::Read {
            key_space: SESSION_OWNER_KEYSPACE,
            key: owner_key(user, group),
            txn_id: None,
        })
        .await;
    let Event::Storage(StorageEvent::ReadResult { value, .. }) = event else {
        panic!("owner index read failed");
    };
    decode_index(value.as_ref()).unwrap()
}

#[test]
fn index_is_bounded() {
    let index = (0..=MAX_GROUP_SESSIONS)
        .map(|_| S3Session::build_access_key(&Ulid::generate().to_string()).unwrap())
        .collect();
    assert_eq!(encode_index(&index), Err(S3SessionError::IndexInconsistent));
}

#[test]
fn owner_key_scoped() {
    let user = UserId::local(Ulid::from_bytes([2u8; 16]), RealmId::from_bytes([1u8; 32]));
    let first = owner_key(user, Ulid::from_bytes([3u8; 16]));
    let second = owner_key(user, Ulid::from_bytes([4u8; 16]));
    assert_ne!(first, second);
    assert_eq!(first.len(), 64);
}

#[tokio::test]
async fn refresh_at_boundary() {
    let (_directory, context) = test_context();
    let encryption_key = CredentialEncryptionKey::derive(&[7u8; 32]);
    let user = UserId::local(Ulid::from_bytes([2u8; 16]), RealmId::from_bytes([1u8; 32]));
    let group = Ulid::from_bytes([3u8; 16]);
    let issuer = [4u8; 32];
    let start = SystemTime::UNIX_EPOCH + Duration::from_secs(1_000);
    let issued = drive(
        CreateS3Operation::new(
            session_config(user, group, start, start + SESSION_MAX_TTL, issuer),
            encryption_key.clone(),
        ),
        &context,
    )
    .await
    .unwrap();
    drive(
        TouchS3Operation::new(TouchS3Config {
            access_key: issued.access_key_id.clone(),
            token_hash: S3Session::hash_token(issued.session_token.expose()),
            now: start + Duration::from_secs(60),
            issued_by: issuer,
        }),
        &context,
    )
    .await
    .unwrap();

    let early = start + Duration::from_secs(55 * 60 - 1);
    let error = drive(
        RefreshS3Operation::new(
            RefreshS3Config {
                access_key: issued.access_key_id.clone(),
                user_identity: user,
                group_id: group,
                now: early,
                expiry: early + SESSION_MAX_TTL,
                path_restrictions: None,
                issued_by: issuer,
            },
            encryption_key.clone(),
        ),
        &context,
    )
    .await
    .unwrap_err();
    assert_eq!(error, S3SessionError::TooEarly);

    let boundary = start + Duration::from_secs(55 * 60);
    let refreshed = drive(
        RefreshS3Operation::new(
            RefreshS3Config {
                access_key: issued.access_key_id.clone(),
                user_identity: user,
                group_id: group,
                now: boundary,
                expiry: boundary + SESSION_MAX_TTL,
                path_restrictions: None,
                issued_by: issuer,
            },
            encryption_key.clone(),
        ),
        &context,
    )
    .await
    .unwrap();
    assert_eq!(refreshed.access_key_id, issued.access_key_id);
    assert_ne!(
        refreshed.secret_access_key.expose(),
        issued.secret_access_key.expose()
    );
    assert_ne!(
        refreshed.session_token.expose(),
        issued.session_token.expose()
    );
    assert_eq!(refreshed.session.last_used_at, None);

    // The replaced pair still verifies requests signed before, until its own expiry.
    let old_token = S3Session::hash_token(issued.session_token.expose());
    let after = boundary + Duration::from_secs(1);
    assert_eq!(
        refreshed
            .session
            .open_secret_for(&encryption_key, Some(&old_token), after)
            .unwrap(),
        issued.secret_access_key.expose()
    );
    drive(
        TouchS3Operation::new(TouchS3Config {
            access_key: refreshed.access_key_id.clone(),
            token_hash: old_token.clone(),
            now: after,
            issued_by: issuer,
        }),
        &context,
    )
    .await
    .unwrap();
    let error = drive(
        TouchS3Operation::new(TouchS3Config {
            access_key: refreshed.access_key_id,
            token_hash: old_token,
            now: start + SESSION_MAX_TTL,
            issued_by: issuer,
        }),
        &context,
    )
    .await
    .unwrap_err();
    assert_eq!(error, S3SessionError::InvalidToken);
}

#[tokio::test]
async fn refresh_keeps_previous() {
    let (_directory, context) = test_context();
    let encryption_key = CredentialEncryptionKey::derive(&[7u8; 32]);
    let user = UserId::local(Ulid::from_bytes([2u8; 16]), RealmId::from_bytes([1u8; 32]));
    let group = Ulid::from_bytes([3u8; 16]);
    let issuer = [4u8; 32];
    let start = SystemTime::UNIX_EPOCH + Duration::from_secs(1_000);
    let expiry = start + SESSION_MAX_TTL;
    let mut config = session_config(user, group, start, expiry, issuer);
    config.session = Some(SessionRef {
        sid: "assistant-session".to_string(),
        kind: SessionKind::Assistant,
        name: None,
        via: None,
    });
    let login = config.session.clone();
    let issued = drive(
        CreateS3Operation::new(config, encryption_key.clone()),
        &context,
    )
    .await
    .unwrap();
    let touch = |token: &Secret, now: SystemTime| {
        TouchS3Operation::new(TouchS3Config {
            access_key: issued.access_key_id.clone(),
            token_hash: S3Session::hash_token(token.expose()),
            now,
            issued_by: issuer,
        })
    };
    let refresh = |now: SystemTime, expiry: SystemTime| {
        RefreshS3Operation::new(
            RefreshS3Config {
                access_key: issued.access_key_id.clone(),
                user_identity: user,
                group_id: group,
                now,
                expiry,
                path_restrictions: None,
                issued_by: issuer,
            },
            encryption_key.clone(),
        )
    };
    drive(touch(&issued.session_token, start), &context)
        .await
        .unwrap();

    // A bearer that caps the expiry leaves nothing to gain from rotating.
    let window = expiry - Duration::from_secs(4 * 60);
    let error = drive(refresh(window, expiry), &context).await.unwrap_err();
    assert_eq!(error, S3SessionError::NotExtended);

    let refreshed = drive(refresh(window, expiry + Duration::from_secs(60)), &context)
        .await
        .unwrap();
    let later = window + Duration::from_secs(1);
    drive(touch(&refreshed.session_token, later), &context)
        .await
        .unwrap();
    let stored = drive(GetS3Operation::new(issued.access_key_id.clone()), &context).await;
    let stored = stored.unwrap().expect("the session is stored");
    assert_eq!(stored.session, login, "a refresh keeps the first session");
    // A second rotation would evict the first pair before its expiry.
    let error = drive(refresh(later, expiry + Duration::from_secs(120)), &context)
        .await
        .unwrap_err();
    assert_eq!(error, S3SessionError::TooEarly);
    drive(
        touch(&issued.session_token, expiry - Duration::from_secs(1)),
        &context,
    )
    .await
    .unwrap();
}

#[tokio::test]
async fn purge_removes_expired() {
    let (_directory, context) = test_context();
    let user = UserId::local(Ulid::from_bytes([2u8; 16]), RealmId::from_bytes([1u8; 32]));
    let group = Ulid::from_bytes([3u8; 16]);
    let issuer = [4u8; 32];
    let now = SystemTime::UNIX_EPOCH + Duration::from_secs(1_000);
    let issued = drive(
        CreateS3Operation::new(
            session_config(user, group, now, now + Duration::from_secs(100), issuer),
            CredentialEncryptionKey::derive(&[7u8; 32]),
        ),
        &context,
    )
    .await
    .unwrap();

    let result = drive(
        PurgeSessionsOperation::new(now + Duration::from_secs(100)),
        &context,
    )
    .await
    .unwrap();
    assert_eq!(result.purged, 1);
    assert_eq!(
        drive(GetS3Operation::new(issued.access_key_id), &context)
            .await
            .unwrap(),
        None
    );
    let owner = context
        .storage_handle
        .send_storage_effect(StorageEffect::Read {
            key_space: SESSION_OWNER_KEYSPACE,
            key: owner_key(user, group),
            txn_id: None,
        })
        .await;
    assert!(matches!(
        owner,
        Event::Storage(StorageEvent::ReadResult { value: None, .. })
    ));
    let expiry = context
        .storage_handle
        .send_storage_effect(StorageEffect::Iter {
            key_space: SESSION_EXPIRY_KEYSPACE,
            prefix: None,
            start: None,
            limit: 1,
            txn_id: None,
        })
        .await;
    assert!(matches!(
        expiry,
        Event::Storage(StorageEvent::IterResult { values, .. }) if values.is_empty()
    ));
}

#[tokio::test]
async fn sessions_bypass_cap() {
    let (_directory, context) = test_context();
    let realm = RealmId::from_bytes([1u8; 32]);
    let user = UserId::local(Ulid::from_bytes([2u8; 16]), realm);
    let group = Ulid::from_bytes([3u8; 16]);
    let far_future = SystemTime::UNIX_EPOCH + Duration::from_secs(4_000_000_000);
    for _ in 0..16 {
        drive(
            CreateUserOperation::new(
                CreateUserConfig {
                    user_identity: user,
                    group_id: group,
                    expiry: far_future,
                    path_restrictions: None,
                    issued_by: [4u8; 32],
                    session: None,
                },
                CredentialEncryptionKey::derive(&[7u8; 32]),
            ),
            &context,
        )
        .await
        .unwrap();
    }
    let now = SystemTime::UNIX_EPOCH + Duration::from_secs(1_000);
    let session = drive(
        CreateS3Operation::new(
            session_config(user, group, now, now + Duration::from_secs(600), [4u8; 32]),
            CredentialEncryptionKey::derive(&[7u8; 32]),
        ),
        &context,
    )
    .await
    .unwrap();
    let listed = drive(
        ListUserOperation::new(ListUserInput {
            user_identity: user,
        }),
        &context,
    )
    .await
    .unwrap();
    assert_eq!(listed.len(), 16);
    assert!(
        listed
            .iter()
            .all(|credential| credential.access_key != session.access_key_id)
    );

    let mut issued = vec![session.access_key_id];
    for _ in 1..MAX_GROUP_SESSIONS {
        issued.push(
            drive(
                CreateS3Operation::new(
                    session_config(user, group, now, now + Duration::from_secs(600), [4u8; 32]),
                    CredentialEncryptionKey::derive(&[7u8; 32]),
                ),
                &context,
            )
            .await
            .unwrap()
            .access_key_id,
        );
    }
    let extra = drive(
        CreateS3Operation::new(
            session_config(user, group, now, now + Duration::from_secs(600), [4u8; 32]),
            CredentialEncryptionKey::derive(&[7u8; 32]),
        ),
        &context,
    )
    .await
    .unwrap();

    let index = owner_index(&context, user, group).await;
    assert_eq!(index.len(), MAX_GROUP_SESSIONS);
    assert!(index.contains(&extra.access_key_id));
    let evicted = issued
        .iter()
        .filter(|access_key| !index.contains(*access_key))
        .collect::<Vec<_>>();
    assert_eq!(evicted.len(), 1);
    assert_eq!(
        drive(GetS3Operation::new(evicted[0].clone()), &context)
            .await
            .unwrap(),
        None
    );
}

#[tokio::test]
async fn evicts_oldest_session() {
    // Issue order comes from the access key ULID, here inverse to expiry order.
    let (_directory, context) = test_context();
    let user = UserId::local(Ulid::from_bytes([2u8; 16]), RealmId::from_bytes([1u8; 32]));
    let group = Ulid::from_bytes([3u8; 16]);
    let encryption_key = CredentialEncryptionKey::derive(&[7u8; 32]);
    let now = SystemTime::UNIX_EPOCH + Duration::from_secs(1_000);
    let mut issued = Vec::new();
    for step in 0..MAX_GROUP_SESSIONS as u64 {
        let ttl = Duration::from_secs(3_600 - step * 600);
        issued.push(
            drive(
                CreateS3Operation::with_key(
                    session_config(user, group, now, now + ttl, [4u8; 32]),
                    Ulid::from_parts(1_000 + step, u128::from(step)).to_string(),
                    encryption_key.clone(),
                ),
                &context,
            )
            .await
            .unwrap()
            .access_key_id,
        );
    }

    let extra = drive(
        CreateS3Operation::with_key(
            session_config(user, group, now, now + Duration::from_secs(600), [4u8; 32]),
            Ulid::from_parts(2_000, 9).to_string(),
            encryption_key,
        ),
        &context,
    )
    .await
    .unwrap();

    let index = owner_index(&context, user, group).await;
    assert_eq!(index.len(), MAX_GROUP_SESSIONS);
    assert!(index.contains(&extra.access_key_id));
    assert!(!index.contains(&issued[0]));
    assert!(issued[1..].iter().all(|key| index.contains(key)));
    assert_eq!(
        drive(GetS3Operation::new(issued[0].clone()), &context)
            .await
            .unwrap(),
        None
    );
    let expiry = context
        .storage_handle
        .send_storage_effect(StorageEffect::Iter {
            key_space: SESSION_EXPIRY_KEYSPACE,
            prefix: None,
            start: None,
            limit: 16,
            txn_id: None,
        })
        .await;
    let Event::Storage(StorageEvent::IterResult { values, .. }) = expiry else {
        panic!("expiry iteration failed");
    };
    let keys = values
        .iter()
        .filter_map(|(key, _)| expiry_parts(key.as_ref()).map(|(_, access_key)| access_key))
        .collect::<BTreeSet<_>>();
    assert_eq!(keys.len(), MAX_GROUP_SESSIONS);
    assert!(!keys.contains(&issued[0]));
}
