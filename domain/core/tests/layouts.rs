//! Compares the stored bytes of fixed sample rows with the golden file of the current layout.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::{HashMap, HashSet};
use std::fs::OpenOptions;
use std::io::{ErrorKind, Write};
use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use aruna_core::admin_documents::AdminDocumentTarget;
use aruna_core::credential_encryption::{
    CredentialEncryptionKey, EncryptedS3Secret, credential_aad,
};
use aruna_core::document::DocumentTarget;
use aruna_core::id::NodeId;
use aruna_core::keyspaces::{
    NODE_STATE_KEY, NODE_STATE_KEYSPACE, OWNER_INDEX_KEYSPACE, S3_SESSION_KEYSPACE,
    USER_ACCESS_KEYSPACE, USER_SESSION_KEYSPACE,
};
use aruna_core::onboarding::OnboardingPhase;
use aruna_core::reducer::AdminDocumentState;
use aruna_core::storage_entries::reducer_state_entry;
use aruna_core::structs::identity::auth::{Actor, PathRestriction, Permission, Role, SessionKind};
use aruna_core::structs::identity::group::{Group, GroupAuthorizationDocument, owner_group_key};
use aruna_core::structs::identity::node_layout::{LAYOUT_NUMBER, LAYOUT_ROW, encode_layout};
use aruna_core::structs::identity::node_state::{
    BootOrigin, PersistedNodeIdentity, PersistedNodeState, PersistedNodeStatus,
};
use aruna_core::structs::identity::realm::{
    RealmAuthorizationDocument, RealmConfigDocument, RealmId,
};
use aruna_core::structs::identity::s3_session::{PreviousCredential, S3Session};
use aruna_core::structs::identity::user::User;
use aruna_core::structs::identity::user::session::UserSession;
use aruna_core::structs::storage::blob::UserAccess;
use aruna_core::user::id::UserId;
use serde::{Deserialize, Serialize};
use ulid::Ulid;

/// Set to write the golden file of the current layout number. An existing file is never written.
const WRITE_SWITCH: &str = "ARUNA_WRITE_LAYOUT";

const REALM: RealmId = RealmId([0x11; 32]);
const USER: UserId = UserId {
    user_ulid: Ulid(0x0197_0000_0000_0000_0000_0000_0000_0001),
    realm_id: REALM,
};
const ALIAS: UserId = UserId {
    user_ulid: Ulid(0x0197_0000_0000_0000_0000_0000_0000_0002),
    realm_id: REALM,
};
const GROUP: Ulid = Ulid(0x0197_0000_0000_0000_0000_0000_0000_0003);
const ROLE: Ulid = Ulid(0x0197_0000_0000_0000_0000_0000_0000_0004);
const EVENT: Ulid = Ulid(0x0197_0000_0000_0000_0000_0000_0000_0005);
const SESSION: Ulid = Ulid(0x0197_0000_0000_0000_0000_0000_0000_0007);

/// One golden file: the layout number it belongs to and the rows sampled under it.
#[derive(Debug, Serialize, Deserialize)]
struct Golden {
    layout: u32,
    records: Vec<Sample>,
}

/// One stored row as the node writes it, with its key and value in hex.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
struct Sample {
    name: String,
    keyspace: String,
    key: String,
    value: String,
}

#[test]
fn rows_match_golden() {
    let samples = [identity_rows(), group_rows(), credential_rows()].concat();
    let produced: HashMap<&str, &Sample> = samples
        .iter()
        .map(|sample| (sample.name.as_str(), sample))
        .collect();
    assert_eq!(
        produced.len(),
        samples.len(),
        "every sample needs its own name"
    );
    let path = golden_path();
    let text = match std::fs::read_to_string(&path) {
        Ok(text) => text,
        Err(error) if error.kind() == ErrorKind::NotFound => {
            write_golden(&path, &samples);
            return;
        }
        Err(error) => panic!("cannot read {}: {error}", path.display()),
    };
    let golden: Golden = serde_json::from_str(&text)
        .unwrap_or_else(|error| panic!("{} is not a golden file: {error}", path.display()));
    assert_eq!(
        golden.layout,
        LAYOUT_NUMBER,
        "{} names another layout",
        path.display()
    );
    // A sample the file lacks is compared from the next layout number on.
    for kept in &golden.records {
        let sample = produced.get(kept.name.as_str()).unwrap_or_else(|| {
            panic!(
                "{} holds `{}`, which no sample writes: a sample is never removed",
                path.display(),
                kept.name
            )
        });
        assert_eq!(
            *sample,
            kept,
            "the stored bytes of `{}` differ from {}. A stored row shape, key layout or keyspace \
             changed: raise LAYOUT_NUMBER, add its `aruna-doctor migrate` step and test, and write \
             the golden file of the new number. Never edit an existing golden file",
            kept.name,
            path.display()
        );
    }
}

/// The node identity, the layout row, the realm documents and the user.
fn identity_rows() -> Vec<Sample> {
    let actor = actor();
    let state = PersistedNodeState {
        boot_origin: BootOrigin::Onboarded,
        status: PersistedNodeStatus::Complete,
        realm_id: REALM,
        net_secret_key: [0x22; 32],
        onboarding_phase: Some(OnboardingPhase::CoreDocumentsFetched),
        onboarding_sync_ticket: Some("sample sync ticket".to_string()),
        identity: PersistedNodeIdentity::Server {
            private_key_pem: "sample issuer key".to_string(),
            delegation_signature: "sample delegation".to_string(),
        },
    };
    let mut config = RealmConfigDocument::default_for_realm(REALM, Vec::new());
    config.seed_default_placement();
    config.description = "sample realm".to_string();
    config.revocation_floor = 3;
    let mut authorization = RealmAuthorizationDocument::default_realm_doc(REALM);
    for role in authorization.roles.values_mut() {
        role.assigned_users.insert(USER);
    }
    // One entry per map or set: more entries encode in hash order, which differs per run.
    let user = User {
        user_id: USER,
        name: "Sample Admin".to_string(),
        subject_ids: vec!["oidc|sample".to_string()],
        alias_user_ids: HashSet::from([ALIAS]),
        attributes: HashMap::from([("email".to_string(), "admin@example.org".to_string())]),
    };
    vec![
        sample(
            "node identity",
            NODE_STATE_KEYSPACE,
            NODE_STATE_KEY,
            &postcard::to_allocvec(&state).expect("node state encodes"),
        ),
        sample(
            "layout number",
            NODE_STATE_KEYSPACE,
            LAYOUT_ROW,
            &encode_layout(LAYOUT_NUMBER),
        ),
        document(
            "realm config",
            DocumentTarget::RealmConfig { realm_id: REALM },
            &config.to_bytes(&actor).expect("realm config encodes"),
        ),
        document(
            "realm authorization",
            DocumentTarget::RealmAuthorization { realm_id: REALM },
            &authorization
                .to_bytes(&actor)
                .expect("realm authorization encodes"),
        ),
        document(
            "user",
            DocumentTarget::User { user_id: USER },
            &user.to_bytes(&actor).expect("user encodes"),
        ),
    ]
}

/// A group, its authorization document with one member, its owner index and its reducer state.
fn group_rows() -> Vec<Sample> {
    let actor = actor();
    let group = Group {
        display_name: "Sample Group".to_string(),
        group_id: GROUP,
        realm_id: REALM,
        roles: HashSet::from([ROLE]),
        owner: USER,
    };
    let role = Role {
        role_id: ROLE,
        name: "admin".to_string(),
        permissions: HashMap::from([(format!("/{REALM}/g/{GROUP}/**"), Permission::WRITE)]),
        assigned_users: HashSet::from([USER]),
    };
    let authorization = GroupAuthorizationDocument {
        group_id: GROUP,
        roles: HashMap::from([(ROLE, role)]),
        policies: Vec::new(),
    };
    let mut state = AdminDocumentState::new(AdminDocumentTarget::Group { group_id: GROUP });
    state.clock.origins.insert(node(), 4);
    state.applied_event_ids.insert(EVENT);
    state.revocation_floor = 5;
    state.revocation_next_expiry = Some(6);
    let (keyspace, key, value) = reducer_state_entry(&state).expect("reducer state encodes");
    vec![
        document(
            "group",
            DocumentTarget::Group { group_id: GROUP },
            &group.to_bytes(&actor).expect("group encodes"),
        ),
        document(
            "group authorization",
            DocumentTarget::GroupAuthorization { group_id: GROUP },
            &authorization
                .to_bytes(&actor)
                .expect("group authorization encodes"),
        ),
        sample(
            "group owner index",
            OWNER_INDEX_KEYSPACE,
            &owner_group_key(USER, GROUP),
            &[],
        ),
        sample("group reducer state", keyspace, &key, &value),
    ]
}

/// An S3 credential, an S3 session and a login session.
fn credential_rows() -> Vec<Sample> {
    let secret_key = CredentialEncryptionKey::derive(&[0x33; 32]);
    let expiry = at(1_800_000_000);
    let issued_by = [0x44; 32];
    let access_key = "SAMPLEKEY1".to_string();
    let aad = credential_aad(&access_key, USER, GROUP, issued_by, expiry);
    let access = UserAccess {
        access_key,
        user_identity: USER,
        group_id: GROUP,
        secret: EncryptedS3Secret::encrypt(&secret_key, "sample secret", &aad, [0x55; 24])
            .expect("secret encrypts"),
        expiry,
        path_restrictions: Some(vec![restriction()]),
        issued_by,
        revoked_at: Some(at(1_790_000_000)),
    };
    let mut session = S3Session {
        access_key: S3Session::build_access_key(&SESSION.to_string()).expect("session key"),
        user_identity: USER,
        group_id: GROUP,
        secret: EncryptedS3Secret::empty(),
        token_hash: "sample session token hash".to_string(),
        expiry,
        path_restrictions: Some(vec![restriction()]),
        issued_by,
        last_used_at: Some(at(1_790_000_100)),
        previous: Some(PreviousCredential {
            secret: EncryptedS3Secret::empty(),
            token_hash: "sample previous token hash".to_string(),
            expiry: at(1_790_000_200),
        }),
    };
    session
        .encrypt_secret(&secret_key, "sample session secret", [0x66; 24])
        .expect("session secret encrypts");
    let login = UserSession {
        sid: "sample-login".to_string(),
        user_id: USER,
        kind: SessionKind::Api,
        label: Some("upgrade-check".to_string()),
        created_at: 1_790_000_300,
        expires_at: 1_800_000_300,
        token_hash: "sample login token hash".to_string(),
        revoked: false,
        via: Some(ALIAS),
    };
    vec![
        sample(
            "s3 credential",
            USER_ACCESS_KEYSPACE,
            access.access_key.as_bytes(),
            &access.to_bytes().expect("credential encodes"),
        ),
        sample(
            "s3 session",
            S3_SESSION_KEYSPACE,
            session.access_key.as_bytes(),
            &session.to_bytes().expect("session encodes"),
        ),
        sample(
            "login session",
            USER_SESSION_KEYSPACE,
            login.sid.as_bytes(),
            &login.to_bytes().expect("login session encodes"),
        ),
    ]
}

/// Writes the golden file of the current number on request, and never over an existing one.
fn write_golden(path: &Path, samples: &[Sample]) {
    assert!(
        std::env::var_os(WRITE_SWITCH).is_some(),
        "{} does not exist. Write the golden file of layout {LAYOUT_NUMBER} with \
         `{WRITE_SWITCH}=1 cargo nextest run -p aruna-core --test layouts` and commit it",
        path.display()
    );
    let golden = Golden {
        layout: LAYOUT_NUMBER,
        records: samples.to_vec(),
    };
    let text = serde_json::to_string_pretty(&golden).expect("golden file encodes") + "\n";
    let mut file = OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(path)
        .unwrap_or_else(|error| panic!("cannot create {}: {error}", path.display()));
    file.write_all(text.as_bytes())
        .unwrap_or_else(|error| panic!("cannot write {}: {error}", path.display()));
}

fn golden_path() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests/layouts")
        .join(format!("{LAYOUT_NUMBER}.json"))
}

fn sample(name: &str, keyspace: &str, key: &[u8], value: &[u8]) -> Sample {
    Sample {
        name: name.to_string(),
        keyspace: keyspace.to_string(),
        key: hex::encode(key),
        value: hex::encode(value),
    }
}

/// An admin document row at the keyspace and key its sync target names.
fn document(name: &str, target: DocumentTarget, value: &[u8]) -> Sample {
    sample(
        name,
        target.storage_keyspace(),
        &target.storage_key(),
        value,
    )
}

fn restriction() -> PathRestriction {
    PathRestriction {
        pattern: format!("/{REALM}/g/{GROUP}/data/**"),
        permission: Permission::READ,
    }
}

fn actor() -> Actor {
    Actor {
        node_id: node(),
        user_id: USER,
        realm_id: REALM,
    }
}

fn node() -> NodeId {
    iroh::SecretKey::from_bytes(&[0x22; 32]).public()
}

fn at(seconds: u64) -> SystemTime {
    UNIX_EPOCH + Duration::from_secs(seconds)
}
