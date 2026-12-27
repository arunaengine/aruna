//! Route tests of the bucket key holders: list them, then remove an explicit grant.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::*;
use crate::auth::UnrestrictedAuth;
use crate::tests::routes::{seed_group_docs, seed_realm_auth, seed_realm_config, test_state};
use aruna_blob::blob::BlobHandler;
use aruna_core::effects::StorageEffect;
use aruna_core::key_seal::{SealedSecret, SeedRng, open_sealed};
use aruna_core::keyspaces::{
    BUCKET_ENCRYPTION_KEYSPACE, BUCKET_HOLDER_KEYSPACE, BUCKET_KEY_KEYSPACE, KEY_COPY_KEYSPACE,
    REALM_CONFIG_KEYSPACE, S3_BUCKET_KEYSPACE, USER_KEY_KEYSPACE, USER_KEYSPACE,
};
use aruna_core::structs::identity::auth::{Actor, NodeCapabilities};
use aruna_core::structs::identity::realm::{RealmConfigDocument, RealmId, RealmNodeKind};
use aruna_core::structs::identity::user::User;
use aruna_core::structs::identity::user::vault::{UserKeyRecord, user_record_key};
use aruna_core::structs::placement::record::PlacementRef;
use aruna_core::structs::storage::blob::{Backend, BackendConfig, BucketInfo};
use aruna_core::structs::storage::encryption::{
    BucketEncryption, BucketHolder, BucketKeyRecord, CopyTarget, EncryptionMode, GrantState,
    SealedCopy, copy_info, public_key_of, seal_copies,
};
use aruna_core::structs::storage::format::Compression;
use aruna_core::user::validation::{MERGED_INTO_ATTRIBUTE, MERGED_PREFIX};
use aruna_core::vault_format::key_fingerprint;
use aruna_p2p::NetHandle;
use aruna_p2p::config::{DiscoveryMethod, NetConfig, RelayMethod};
use aruna_runner::driver::DriverContext;
use aruna_storage::storage::memory::MemoryStorage;
use std::collections::HashMap;
use std::time::SystemTime;
use tempfile::TempDir;

const BUCKET_ID: Ulid = Ulid::from_bytes([4; 16]);
const BUCKET: &str = "keys";

struct Fixture {
    _dir: TempDir,
    state: Arc<ServerState>,
    owner: AuthContext,
    grantee: UserId,
}

/// A node with a blob plane, a group owned by `owner` and one bucket of that group.
async fn fixture() -> Fixture {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().to_str().unwrap();
    let storage = MemoryStorage::open();
    storage.open_vault(aruna_core::node::vault::NodeVaultKey::random());
    let realm_id = RealmId([3; 32]);
    let config = NetConfig {
        bind_addr: "127.0.0.1:0".parse().unwrap(),
        realm_id,
        discovery_method: DiscoveryMethod::None,
        relay_method: RelayMethod::None,
        ..NetConfig::default()
    };
    let net = NetHandle::new(config, storage.clone()).await.unwrap();
    let backend = BackendConfig {
        backend_type: Backend::FileSystem,
        root: format!("{root}/blobs"),
        service_config: HashMap::new(),
        bucket_prefix: Some("aruna-".to_string()),
        max_bucket_size: Some(1_000_000),
        multipart_bucket: Some("multipart".to_string()),
        timeouts: Default::default(),
    };
    let blob = BlobHandler::new(backend, storage.clone(), net.clone())
        .await
        .unwrap();
    let node_id = net.node_id();
    let context = Arc::new(DriverContext {
        storage_handle: storage,
        net_handle: Some(net),
        blob_handle: Some(blob),
        graph_handle: None,
        task_handle: None,
        compute_handle: None,
        outbound_handle: None,
        vfs_handle: None,
        jobs_runtime: None,
        query_handle: None,
    });
    let owner = UserId::local(Ulid::generate(), realm_id);
    let actor = Actor {
        node_id,
        user_id: owner,
        realm_id,
    };
    let group_id = Ulid::generate();
    seed_realm_config(&context, realm_id, &actor).await;
    seed_realm_auth(&context, realm_id, &actor).await;
    seed_group_docs(&context, realm_id, &actor, group_id, "keys", owner).await;
    let info = BucketInfo {
        group_id,
        created_at: SystemTime::UNIX_EPOCH,
        created_by: owner,
        cors_configuration: None,
        storage_routing: Vec::new(),
        placement_policies: Vec::new(),
        placement_policy_generation: 0,
        compression: Compression::Off,
        distribution: None,
    };
    let capabilities = NodeCapabilities::user_node(realm_id).unwrap();
    let state = Arc::new(test_state(context, realm_id, node_id, capabilities).await);
    write_row(
        &state,
        S3_BUCKET_KEYSPACE,
        BUCKET.into(),
        info.to_bytes().unwrap(),
    )
    .await;
    Fixture {
        _dir: dir,
        state,
        owner: AuthContext {
            user_id: owner,
            realm_id,
            path_restrictions: None,
            session: None,
        },
        grantee: UserId::local(Ulid::generate(), realm_id),
    }
}

async fn write_row(state: &ServerState, key_space: &'static str, key: Vec<u8>, value: Vec<u8>) {
    let write = StorageEffect::Write {
        key_space,
        key: key.into(),
        value: value.into(),
        txn_id: None,
    };
    state
        .get_ctx()
        .storage_handle
        .send_storage_effect(write)
        .await;
}

fn copy(user_id: UserId, seed: u8) -> SealedCopy {
    SealedCopy {
        key: BucketKeyRef::new(BUCKET_ID, 1),
        user_id,
        key_record: Ulid::from_bytes([seed; 16]),
        key_id: "slot".to_string(),
        enc: [seed; 32],
        ciphertext: vec![seed; 48],
        created_at_ms: 1,
    }
}

#[tokio::test]
async fn lists_then_removes() {
    let fixture = fixture().await;
    let (owner, grantee) = (fixture.owner.user_id, fixture.grantee);
    let settings = BucketEncryption {
        mode: EncryptionMode::VaultLocked,
        bucket_id: Some(BUCKET_ID),
        key_generation: 1,
        storage_generation: 1,
        ..Default::default()
    };
    let key = BucketKeyRef::new(BUCKET_ID, 1);
    let record = BucketKeyRecord::new(key, Ulid::from_bytes([8; 16]), [7; 32], 1);
    let grant = BucketHolder {
        bucket_id: BUCKET_ID,
        user_id: grantee,
        origin: HolderOrigin::Explicit,
        state: GrantState::Ready,
        granted_by: owner,
        granted_at_ms: 1,
    };
    let (owner_copy, grantee_copy) = (copy(owner, 1), copy(grantee, 2));
    let rows = [
        (
            BUCKET_ENCRYPTION_KEYSPACE,
            BUCKET.as_bytes().to_vec(),
            settings.to_bytes().unwrap(),
        ),
        (BUCKET_KEY_KEYSPACE, key.key(), record.to_bytes().unwrap()),
        (
            BUCKET_HOLDER_KEYSPACE,
            grant.key(),
            grant.to_bytes().unwrap(),
        ),
        (
            KEY_COPY_KEYSPACE,
            owner_copy.key(),
            owner_copy.to_bytes().unwrap(),
        ),
        (
            KEY_COPY_KEYSPACE,
            grantee_copy.key(),
            grantee_copy.to_bytes().unwrap(),
        ),
    ];
    for (key_space, key, value) in rows {
        write_row(&fixture.state, key_space, key, value).await;
    }
    let list = || {
        list_holders(
            State(fixture.state.clone()),
            UnrestrictedAuth(fixture.owner.clone()),
            Path(BUCKET.to_string()),
        )
    };

    let Json(before) = list().await.unwrap();
    let users: Vec<_> = before
        .holders
        .iter()
        .map(|holder| holder.user_id.clone())
        .collect();
    assert!(users.contains(&grantee.to_string()));
    let removed = remove_holder(
        State(fixture.state.clone()),
        UnrestrictedAuth(fixture.owner.clone()),
        Path((BUCKET.to_string(), grantee.to_string())),
        Query(RemovalQuery {
            revision: before.revision.clone(),
            confirm_recovery: true,
        }),
    )
    .await
    .unwrap();
    assert_eq!(removed, StatusCode::NO_CONTENT);

    let Json(after) = list().await.unwrap();
    assert!(
        after
            .holders
            .iter()
            .all(|holder| holder.user_id != grantee.to_string())
    );
    assert_ne!(after.revision, before.revision);
    // The old revision no longer names the current holders.
    let stale = remove_holder(
        State(fixture.state.clone()),
        UnrestrictedAuth(fixture.owner.clone()),
        Path((BUCKET.to_string(), grantee.to_string())),
        Query(RemovalQuery {
            revision: before.revision,
            confirm_recovery: true,
        }),
    )
    .await
    .unwrap_err();
    assert!(matches!(
        stale.status_code(),
        StatusCode::CONFLICT | StatusCode::NOT_FOUND
    ));
}

#[tokio::test]
async fn federated_keys_checked() {
    // Users of another realm get a grant and are refused an extension only as non-holders.
    let fixture = fixture().await;
    let foreign = UserId::new(Ulid::generate(), RealmId([9; 32]));
    let settings = BucketEncryption {
        mode: EncryptionMode::VaultLocked,
        bucket_id: Some(BUCKET_ID),
        key_generation: 1,
        storage_generation: 1,
        ..Default::default()
    };
    let key = BucketKeyRef::new(BUCKET_ID, 1);
    let record = BucketKeyRecord::new(key, Ulid::from_bytes([8; 16]), [7; 32], 1);
    let rows = [
        (
            BUCKET_ENCRYPTION_KEYSPACE,
            BUCKET.as_bytes().to_vec(),
            settings.to_bytes().unwrap(),
        ),
        (BUCKET_KEY_KEYSPACE, key.key(), record.to_bytes().unwrap()),
    ];
    for (key_space, key, value) in rows {
        write_row(&fixture.state, key_space, key, value).await;
    }
    let Json(grant) = grant_holder(
        State(fixture.state.clone()),
        UnrestrictedAuth(fixture.owner.clone()),
        Path(BUCKET.to_string()),
        JsonBody(GrantRequest {
            user_id: foreign.to_string(),
        }),
    )
    .await
    .unwrap();
    assert_eq!(grant.user_id, foreign.to_string());
    let anonymous = grant_holder(
        State(fixture.state.clone()),
        UnrestrictedAuth(fixture.owner.clone()),
        Path(BUCKET.to_string()),
        JsonBody(GrantRequest {
            user_id: UserId::nil(RealmId([9; 32])).to_string(),
        }),
    )
    .await;
    assert!(matches!(anonymous, Err(ServerError::BadRequestReason(_))));
    let stranger = AuthContext {
        user_id: UserId::new(Ulid::generate(), RealmId([9; 32])),
        ..fixture.owner.clone()
    };
    let extend = extend_unlock(
        State(fixture.state.clone()),
        UnrestrictedAuth(stranger),
        Path(BUCKET.to_string()),
        JsonBody(ExtendRequest {
            generation: 1,
            session_id: Ulid::generate().to_string(),
            duration_ms: None,
        }),
    )
    .await
    .unwrap_err();
    assert!(matches!(
        extend,
        ServerError::Refused(StatusCode::FORBIDDEN, "not_holder", _)
    ));
}

/// Locks the bucket, made by `creator`, with a key whose only copy is sealed to the vault key
/// `[6; 32]` of `holder`. Answers the bucket's private key.
async fn locked_bucket(fixture: &Fixture, creator: UserId, holder: UserId) -> SecretBytes {
    let realm_id = fixture.owner.realm_id;
    let mut info = bucket_info(&fixture.state, BUCKET).await.unwrap();
    info.created_by = creator;
    let settings = BucketEncryption {
        mode: EncryptionMode::VaultLocked,
        bucket_id: Some(BUCKET_ID),
        key_generation: 1,
        storage_generation: 1,
        ..Default::default()
    };
    let key = BucketKeyRef::new(BUCKET_ID, 1);
    let private = SecretBytes::new(vec![5; 32]);
    let public = public_key_of(&private).unwrap();
    let record = BucketKeyRecord::new(key, Ulid::from_bytes([8; 16]), public, 1);
    let target = CopyTarget {
        user_id: holder,
        key_record: Ulid::from_bytes([1; 16]),
        key_id: "slot".to_string(),
        public_key: public_key_of(&SecretBytes::new(vec![6; 32])).unwrap(),
    };
    let node_id = fixture.state.get_node_id();
    let (origin, mut rng) = ((realm_id, node_id), SeedRng::new(&[7; 32]));
    let sealed = seal_copies(key, &public, &private, origin, &[target], 1, &mut rng)
        .unwrap()
        .remove(0);
    let rows = [
        (
            S3_BUCKET_KEYSPACE,
            BUCKET.as_bytes().to_vec(),
            info.to_bytes().unwrap(),
        ),
        (
            BUCKET_ENCRYPTION_KEYSPACE,
            BUCKET.as_bytes().to_vec(),
            settings.to_bytes().unwrap(),
        ),
        (BUCKET_KEY_KEYSPACE, key.key(), record.to_bytes().unwrap()),
        (KEY_COPY_KEYSPACE, sealed.key(), sealed.to_bytes().unwrap()),
    ];
    for (key_space, key, value) in rows {
        write_row(&fixture.state, key_space, key, value).await;
    }
    private
}

/// Stores a user's record with these merge attributes.
async fn store_user(fixture: &Fixture, user_id: UserId, attributes: Vec<(String, UserId)>) {
    let attributes = attributes
        .into_iter()
        .map(|(key, user)| (key, user.to_string()));
    let user = User {
        user_id,
        name: "person".to_string(),
        subject_ids: Vec::new(),
        alias_user_ids: Default::default(),
        attributes: attributes.collect(),
    };
    let actor = Actor {
        node_id: fixture.state.get_node_id(),
        user_id,
        realm_id: user_id.realm_id,
    };
    let row = user.to_bytes(&actor).unwrap();
    write_row(&fixture.state, USER_KEYSPACE, user_id.to_bytes(), row).await;
}

/// The attribute that lists `merged` on the account it was merged into.
fn lists(merged: UserId) -> (String, UserId) {
    (format!("{MERGED_PREFIX}{}", merged.user_ulid), merged)
}

async fn unlock(
    fixture: &Fixture,
    auth: &AuthContext,
    opened: &[u8],
) -> ServerResult<Json<UnlockView>> {
    unlock_bucket(
        State(fixture.state.clone()),
        UnrestrictedAuth(auth.clone()),
        Path(BUCKET.to_string()),
        Query(UnlockQuery {
            bucket_id: BUCKET_ID.to_string(),
            generation: 1,
            duration_ms: None,
        }),
        Bytes::copy_from_slice(opened),
    )
    .await
}

async fn copies_of(fixture: &Fixture, auth: &AuthContext) -> ServerResult<Json<CopiesResponse>> {
    my_copies(
        State(fixture.state.clone()),
        UnrestrictedAuth(auth.clone()),
        Path(BUCKET.to_string()),
        Query(CopiesQuery { generation: 1 }),
    )
    .await
}

#[tokio::test]
async fn merged_holder_unlocks() {
    // The only sealed copy belongs to an account merged into the caller, whose vault opens it.
    let fixture = fixture().await;
    let (admin, merged) = (fixture.owner.user_id, fixture.grantee);
    let realm_id = fixture.owner.realm_id;
    let private = locked_bucket(&fixture, merged, merged).await;
    let info = bucket_info(&fixture.state, BUCKET).await.unwrap();
    let (key, node_id) = (BucketKeyRef::new(BUCKET_ID, 1), fixture.state.get_node_id());
    // The group role moved with the merge, or an admin granted the key; a merge must be recorded.
    let plain = UserId::local(Ulid::generate(), realm_id);
    let grant = BucketHolder {
        bucket_id: BUCKET_ID,
        user_id: plain,
        origin: HolderOrigin::Explicit,
        state: GrantState::Pending,
        granted_by: admin,
        granted_at_ms: 1,
    };
    let row = grant.to_bytes().unwrap();
    write_row(&fixture.state, BUCKET_HOLDER_KEYSPACE, grant.key(), row).await;
    for caller in [admin, plain] {
        let auth = AuthContext {
            user_id: caller,
            ..fixture.owner.clone()
        };
        assert!(matches!(
            unlock(&fixture, &auth, private.expose()).await,
            Err(ServerError::Refused(StatusCode::CONFLICT, "no_copy", _))
        ));
        store_user(&fixture, caller, vec![lists(merged)]).await;
        let back = (MERGED_INTO_ATTRIBUTE.to_string(), caller);
        store_user(&fixture, merged, vec![back]).await;
        let Json(copies) = copies_of(&fixture, &auth).await.unwrap();
        assert_eq!(copies.copies.len(), 1);
        // A client opens the copy with what the answer holds; its own id is not in the seal.
        let answer = serde_json::to_value(&copies.copies[0]).unwrap();
        let text = |field: &str| answer[field].as_str().expect(field);
        let bytes = |field: &str| BASE64_STANDARD.decode(text(field)).unwrap();
        let sealed = SealedSecret {
            enc: bytes("enc").try_into().unwrap(),
            ciphertext: bytes("ciphertext"),
        };
        let open = |user_id: UserId| {
            let record = text("key_record").parse().unwrap();
            let info = copy_info(realm_id, node_id, key, user_id, record);
            open_sealed(&[6; 32], &sealed, &info, &[])
        };
        assert!(open(caller).is_err());
        let opened = open(text("user_id").parse().unwrap()).unwrap();
        let status = current_status(&fixture.state, BUCKET.into(), info.group_id, caller).await;
        assert!(status.unwrap().caller.ready_copy);
        assert_eq!(
            unlock(&fixture, &auth, &opened).await.unwrap().0.state,
            "unlocked"
        );
    }
}

#[tokio::test]
async fn merged_accounts_count() {
    // The older account made the bucket or was granted its key, and no caller administers the
    // group. Only the person it was merged into holds the key, and both records must say so.
    for granted in [false, true] {
        let fixture = fixture().await;
        let (admin, older) = (fixture.owner.user_id, fixture.grantee);
        let creator = if granted { admin } else { older };
        let private = locked_bucket(&fixture, creator, older).await;
        if granted {
            let grant = BucketHolder {
                bucket_id: BUCKET_ID,
                user_id: older,
                origin: HolderOrigin::Explicit,
                state: GrantState::Ready,
                granted_by: admin,
                granted_at_ms: 1,
            };
            let row = grant.to_bytes().unwrap();
            write_row(&fixture.state, BUCKET_HOLDER_KEYSPACE, grant.key(), row).await;
        }
        let group_id = bucket_info(&fixture.state, BUCKET).await.unwrap().group_id;
        for (claims, confirmed) in [(false, false), (true, false), (false, true), (true, true)] {
            let caller = UserId::local(Ulid::generate(), admin.realm_id);
            let other = UserId::local(Ulid::generate(), admin.realm_id);
            let auth = AuthContext {
                user_id: caller,
                ..fixture.owner.clone()
            };
            let listed = if claims {
                vec![lists(older)]
            } else {
                Vec::new()
            };
            store_user(&fixture, caller, listed).await;
            let primary = if confirmed { caller } else { other };
            let back = (MERGED_INTO_ATTRIBUTE.to_string(), primary);
            store_user(&fixture, older, vec![back]).await;

            let holds = claims && confirmed;
            let case = format!("granted {granted}, claims {claims}, confirmed {confirmed}");
            let copies = copies_of(&fixture, &auth)
                .await
                .map(|Json(all)| all.copies.len());
            let unlocked = unlock(&fixture, &auth, private.expose()).await;
            let status = current_status(&fixture.state, BUCKET.into(), group_id, caller).await;
            assert_eq!(status.unwrap().caller.holder, holds, "{case}");
            let lock = lock_bucket(
                State(fixture.state.clone()),
                UnrestrictedAuth(auth.clone()),
                Path(BUCKET.to_string()),
            );
            let locked = lock.await;
            if holds {
                assert_eq!(copies.unwrap(), 1, "{case}");
                assert_eq!(unlocked.unwrap().0.state, "unlocked", "{case}");
                assert_eq!(locked.unwrap().0.state, "locked", "{case}");
                continue;
            }
            for refused in [copies.map(drop), unlocked.map(drop), locked.map(drop)] {
                let refused = refused.unwrap_err();
                assert!(
                    matches!(
                        refused,
                        ServerError::Refused(StatusCode::FORBIDDEN, "not_holder", _)
                    ),
                    "{case}: {refused:?}"
                );
            }
        }
    }
}

#[tokio::test]
async fn merged_vault_once() {
    // The creator was merged into the group admin, so one vault opens both of their copies. The
    // granted user is the only other vault, and its removal must ask before it breaks the rule.
    let fixture = fixture().await;
    let (admin, older) = (fixture.owner.user_id, fixture.grantee);
    let other = UserId::local(Ulid::generate(), admin.realm_id);
    locked_bucket(&fixture, older, older).await;
    store_user(&fixture, admin, vec![lists(older)]).await;
    let back = (MERGED_INTO_ATTRIBUTE.to_string(), admin);
    store_user(&fixture, older, vec![back]).await;
    let grant = BucketHolder {
        bucket_id: BUCKET_ID,
        user_id: other,
        origin: HolderOrigin::Explicit,
        state: GrantState::Ready,
        granted_by: admin,
        granted_at_ms: 1,
    };
    let row = grant.to_bytes().unwrap();
    write_row(&fixture.state, BUCKET_HOLDER_KEYSPACE, grant.key(), row).await;
    for sealed in [copy(admin, 2), copy(other, 3)] {
        let row = sealed.to_bytes().unwrap();
        write_row(&fixture.state, KEY_COPY_KEYSPACE, sealed.key(), row).await;
    }
    let Json(before) = list_holders(
        State(fixture.state.clone()),
        UnrestrictedAuth(fixture.owner.clone()),
        Path(BUCKET.to_string()),
    )
    .await
    .unwrap();
    let removed = remove_holder(
        State(fixture.state.clone()),
        UnrestrictedAuth(fixture.owner.clone()),
        Path((BUCKET.to_string(), other.to_string())),
        Query(RemovalQuery {
            revision: before.revision,
            confirm_recovery: false,
        }),
    )
    .await;
    assert!(
        matches!(
            removed,
            Err(ServerError::Refused(
                StatusCode::CONFLICT,
                "recovery_confirmation_required",
                _
            ))
        ),
        "{removed:?} with {:?}",
        before.recovery
    );
    // Every account stays listed as a holder; only the count joins the two.
    assert_eq!(before.holders.len(), 3);
    assert_eq!(before.recovery.ready_holders, Some(2));
}

/// Stores an explicit grant of `user_id` in this state.
async fn store_grant(fixture: &Fixture, user_id: UserId, state: GrantState) {
    let grant = BucketHolder {
        bucket_id: BUCKET_ID,
        user_id,
        origin: HolderOrigin::Explicit,
        state,
        granted_by: fixture.owner.user_id,
        granted_at_ms: 1,
    };
    let row = grant.to_bytes().unwrap();
    write_row(&fixture.state, BUCKET_HOLDER_KEYSPACE, grant.key(), row).await;
}

/// Unlocks the bucket as its owner, which seals the missing copies, and locks it again. Answers
/// the state of the only grant and the owners of the copies.
async fn seal_round(fixture: &Fixture, private: &SecretBytes) -> (GrantState, Vec<UserId>) {
    let opened = unlock(fixture, &fixture.owner, private.expose()).await;
    assert_eq!(opened.unwrap().0.state, "unlocked");
    let locked = lock_bucket(
        State(fixture.state.clone()),
        UnrestrictedAuth(fixture.owner.clone()),
        Path(BUCKET.to_string()),
    );
    let _ = locked.await.unwrap();
    let group_id = bucket_info(&fixture.state, BUCKET).await.unwrap().group_id;
    let snapshot = read_snapshot(&fixture.state, BUCKET, group_id).await;
    let snapshot = snapshot.unwrap();
    let owners = snapshot.copies.iter().map(|copy| copy.user_id).collect();
    (snapshot.grants[0].state, owners)
}

#[tokio::test]
async fn merged_grant_sealed() {
    // The older account was granted the key and never had one of its own; it was then merged.
    let fixture = fixture().await;
    let (admin, older) = (fixture.owner.user_id, fixture.grantee);
    let (realm_id, node_id) = (admin.realm_id, fixture.state.get_node_id());
    let primary = UserId::local(Ulid::generate(), realm_id);
    let mut realm = RealmConfigDocument::new(realm_id, Vec::new(), 1);
    realm.seed_default_placement();
    realm.ensure_node(node_id, RealmNodeKind::Management);
    let actor = Actor {
        node_id,
        user_id: admin,
        realm_id,
    };
    let row = realm.to_bytes(&actor).unwrap();
    let key = realm_id.as_bytes().to_vec();
    write_row(&fixture.state, REALM_CONFIG_KEYSPACE, key, row).await;
    let public_key = public_key_of(&SecretBytes::new(vec![9; 32])).unwrap();
    let record = UserKeyRecord {
        realm_id,
        user_id: primary,
        record_id: Ulid::from_bytes([9; 16]),
        key_id: "slot".to_string(),
        public_key,
        fingerprint: key_fingerprint(&public_key),
        has_recovery: true,
        node_id,
        placement: PlacementRef::NIL,
        created_at_ms: 1,
        signature: None,
    };
    let key = user_record_key(primary, record.record_id).to_vec();
    let row = record.to_bytes().unwrap();
    write_row(&fixture.state, USER_KEY_KEYSPACE, key, row).await;
    let private = locked_bucket(&fixture, admin, admin).await;
    store_grant(&fixture, older, GrantState::Pending).await;

    // A merge that only one of the two records names hands out nothing.
    let back = || vec![(MERGED_INTO_ATTRIBUTE.to_string(), primary)];
    for (listed, pointed) in [(vec![lists(older)], Vec::new()), (Vec::new(), back())] {
        store_user(&fixture, primary, listed).await;
        store_user(&fixture, older, pointed).await;
        let round = seal_round(&fixture, &private).await;
        assert_eq!(round, (GrantState::Pending, vec![admin]));
    }
    // Once both do, the next unlock by anybody seals a copy to the account that is left.
    store_user(&fixture, primary, vec![lists(older)]).await;
    let (state, mut owners) = seal_round(&fixture, &private).await;
    owners.retain(|owner| *owner != admin);
    assert_eq!((state, owners), (GrantState::Ready, vec![primary]));
    // A grant that waits although that account has its copy already does not wait for ever.
    store_grant(&fixture, older, GrantState::Pending).await;
    assert_eq!(seal_round(&fixture, &private).await.0, GrantState::Ready);

    // The account that is left opens its copy with its own key and unlocks the bucket alone.
    let auth = AuthContext {
        user_id: primary,
        ..fixture.owner.clone()
    };
    let Json(answer) = copies_of(&fixture, &auth).await.unwrap();
    let copy = &answer.copies[0];
    let bytes = |text: &String| BASE64_STANDARD.decode(text).unwrap();
    let sealed = SealedSecret {
        enc: bytes(&copy.enc).try_into().unwrap(),
        ciphertext: bytes(&copy.ciphertext),
    };
    let key = BucketKeyRef::new(BUCKET_ID, 1);
    let info = copy_info(realm_id, node_id, key, primary, record.record_id);
    let opened = open_sealed(&[9; 32], &sealed, &info, &[]).unwrap();
    let view = unlock(&fixture, &auth, &opened).await.unwrap().0;
    assert_eq!(view.state, "unlocked");
}

#[tokio::test]
async fn last_grant_deletes() {
    // Both accounts of a person were granted the key. The copies of both stay with the first
    // removal, whichever grant it takes, and go with the second one.
    for older_first in [true, false] {
        let fixture = fixture().await;
        let (admin, older) = (fixture.owner.user_id, fixture.grantee);
        let primary = UserId::local(Ulid::generate(), admin.realm_id);
        locked_bucket(&fixture, admin, admin).await;
        store_user(&fixture, primary, vec![lists(older)]).await;
        let back = (MERGED_INTO_ATTRIBUTE.to_string(), primary);
        store_user(&fixture, older, vec![back]).await;
        for (user_id, seed) in [(older, 2), (primary, 3)] {
            store_grant(&fixture, user_id, GrantState::Ready).await;
            let sealed = copy(user_id, seed);
            let row = sealed.to_bytes().unwrap();
            write_row(&fixture.state, KEY_COPY_KEYSPACE, sealed.key(), row).await;
        }
        let mut targets = [older, primary];
        if !older_first {
            targets.reverse();
        }
        let group_id = bucket_info(&fixture.state, BUCKET).await.unwrap().group_id;
        let mut left = Vec::new();
        for target in targets {
            let listed = list_holders(
                State(fixture.state.clone()),
                UnrestrictedAuth(fixture.owner.clone()),
                Path(BUCKET.to_string()),
            );
            let removed = remove_holder(
                State(fixture.state.clone()),
                UnrestrictedAuth(fixture.owner.clone()),
                Path((BUCKET.to_string(), target.to_string())),
                Query(RemovalQuery {
                    revision: listed.await.unwrap().0.revision,
                    confirm_recovery: true,
                }),
            );
            assert_eq!(removed.await.unwrap(), StatusCode::NO_CONTENT);
            let snapshot = read_snapshot(&fixture.state, BUCKET, group_id).await;
            left.push(snapshot.unwrap().copies.len());
        }
        assert_eq!(left, [3, 1], "older first: {older_first}");
    }
}
