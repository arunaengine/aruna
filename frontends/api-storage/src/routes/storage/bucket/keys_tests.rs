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
    S3_BUCKET_KEYSPACE, USER_KEYSPACE,
};
use aruna_core::structs::identity::auth::{Actor, NodeCapabilities};
use aruna_core::structs::identity::realm::RealmId;
use aruna_core::structs::identity::user::User;
use aruna_core::structs::storage::blob::{Backend, BackendConfig, BucketInfo};
use aruna_core::structs::storage::encryption::{
    BucketEncryption, BucketHolder, BucketKeyRecord, CopyTarget, EncryptionMode, GrantState,
    SealedCopy, copy_info, public_key_of, seal_copies,
};
use aruna_core::structs::storage::format::Compression;
use aruna_core::user::validation::MERGED_PREFIX;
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

#[tokio::test]
async fn merged_holder_unlocks() {
    // The only sealed copy belongs to an account merged into the caller, whose vault opens it.
    let fixture = fixture().await;
    let (admin, merged) = (fixture.owner.user_id, fixture.grantee);
    let realm_id = fixture.owner.realm_id;
    let mut info = bucket_info(&fixture.state, BUCKET).await.unwrap();
    info.created_by = merged;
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
    let vault_key = [6; 32];
    let target = CopyTarget {
        user_id: merged,
        key_record: Ulid::from_bytes([1; 16]),
        key_id: "slot".to_string(),
        public_key: public_key_of(&SecretBytes::new(vault_key.to_vec())).unwrap(),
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
    let unlock = |auth: &AuthContext, opened: &[u8]| {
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
    };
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
            unlock(&auth, private.expose()).await,
            Err(ServerError::Refused(StatusCode::CONFLICT, "no_copy", _))
        ));
        let user = User {
            user_id: caller,
            name: "primary".to_string(),
            subject_ids: Vec::new(),
            alias_user_ids: Default::default(),
            attributes: HashMap::from([(
                format!("{MERGED_PREFIX}{}", merged.user_ulid),
                merged.to_string(),
            )]),
        };
        let actor = Actor {
            node_id,
            user_id: caller,
            realm_id,
        };
        let row = user.to_bytes(&actor).unwrap();
        write_row(&fixture.state, USER_KEYSPACE, caller.to_bytes(), row).await;
        let Json(copies) = my_copies(
            State(fixture.state.clone()),
            UnrestrictedAuth(auth.clone()),
            Path(BUCKET.to_string()),
            Query(CopiesQuery { generation: 1 }),
        )
        .await
        .unwrap();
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
            open_sealed(&vault_key, &sealed, &info, &[])
        };
        assert!(open(caller).is_err());
        let opened = open(text("user_id").parse().unwrap()).unwrap();
        let status = current_status(&fixture.state, BUCKET.into(), info.group_id, caller).await;
        assert!(status.unwrap().caller.ready_copy);
        assert_eq!(unlock(&auth, &opened).await.unwrap().0.state, "unlocked");
    }
}
