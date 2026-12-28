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
use aruna_core::keyspaces::COMPUTE_DEPARTURE_KEYSPACE;
use aruna_core::keyspaces::{
    BLOB_HEAD_KEYSPACE, BLOB_LOCATIONS_KEYSPACE, BLOB_VERSIONS_KEYSPACE, BUCKET_CREATION_KEYSPACE,
    FILE_PROOF_KEYSPACE, NODE_STATE_KEY, NODE_STATE_KEYSPACE, OBJECT_METADATA_KEYSPACE,
    OWNER_INDEX_KEYSPACE, S3_BUCKET_KEYSPACE, S3_SESSION_KEYSPACE, UPLOAD_KEYSPACE,
    UPLOAD_PART_KEYSPACE, USER_ACCESS_KEYSPACE, USER_SESSION_KEYSPACE,
};
use aruna_core::node::state::{HEARTBEAT_FLOOR_KEY, encode_floor};
use aruna_core::onboarding::OnboardingPhase;
use aruna_core::reducer::AdminDocumentState;
use aruna_core::storage_entries::{reducer_state_entry, registry_write_entries};
use aruna_core::structs::checksum::{HASH_CRC32, HASH_MD5, HASH_SHA256};
use aruna_core::structs::identity::auth::{
    Actor, AuthContext, PathRestriction, Permission, Role, SessionKind,
};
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
use aruna_core::structs::placement::policy::PlacementPolicyRef;
use aruna_core::structs::placement::record::PlacementRef;
use aruna_core::structs::storage::blob::{
    BackendLocation, BackendRef, BlobHeadKey, BlobLocationKey, BlobVersion, BucketInfo,
    CurrentVersionPointer, UserAccess, VersionKey,
};
use aruna_core::structs::storage::distribution::statement::SetRoot;
use aruna_core::structs::storage::distribution::{KeyRange, OriginalEpoch};
use aruna_core::structs::storage::format::{Compression, EncodingClass, StoredFormat};
use aruna_core::structs::storage::metadata_registry::MetadataRegistryRecord;
use aruna_core::structs::storage::multipart::{
    MultipartChecksumHint, MultipartChecksumType, MultipartObjectKey, MultipartObjectPart,
    MultipartObjectSummary, MultipartPart, MultipartPartKey, MultipartUpload,
    MultipartUploadStatus,
};
use aruna_core::structs::storage::proof::{FileProof, proof_id, proof_key};
use aruna_core::structs::storage::routing::{RoutingTarget, StorageRoutingRule};
use aruna_core::structs::sync_relationship::SyncRelationship;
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
const LAST_EVENT: Ulid = Ulid(0x0197_0000_0000_0000_0000_0000_0000_0006);
const SESSION: Ulid = Ulid(0x0197_0000_0000_0000_0000_0000_0000_0007);
const CREATION: Ulid = Ulid(0x0197_0000_0000_0000_0000_0000_0000_0008);
const VERSION: Ulid = Ulid(0x0197_0000_0000_0000_0000_0000_0000_0009);
const LIFE: Ulid = Ulid(0x0197_0000_0000_0000_0000_0000_0000_000a);
const LOCATION: Ulid = Ulid(0x0197_0000_0000_0000_0000_0000_0000_000b);
const UPLOAD: Ulid = Ulid(0x0197_0000_0000_0000_0000_0000_0000_000c);
const DOCUMENT: Ulid = Ulid(0x0197_0000_0000_0000_0000_0000_0000_000d);
const STRATEGY: Ulid = Ulid(0x0197_0000_0000_0000_0000_0000_0000_000e);
const POLICY: Ulid = Ulid(0x0197_0000_0000_0000_0000_0000_0000_000f);
const RUN: Ulid = Ulid(0x0197_0000_0000_0000_0000_0000_0000_0010);
const WORKFLOW: Ulid = Ulid(0x0197_0000_0000_0000_0000_0000_0000_0011);
const RELATIONSHIP: Ulid = Ulid(0x0197_0000_0000_0000_0000_0000_0000_0012);
const QUEUED: Ulid = Ulid(0x0197_0000_0000_0000_0000_0000_0000_0013);
const MEMBER: Ulid = Ulid(0x0197_0000_0000_0000_0000_0000_0000_0014);
const CLEANUP: Ulid = Ulid(0x0197_0000_0000_0000_0000_0000_0000_0015);
const IMPORT: Ulid = Ulid(0x0197_0000_0000_0000_0000_0000_0000_0016);
const ATTEMPT: Ulid = Ulid(0x0197_0000_0000_0000_0000_0000_0000_0017);
const OUTBOX: Ulid = Ulid(0x0197_0000_0000_0000_0000_0000_0000_0018);
const NOTICE: Ulid = Ulid(0x0197_0000_0000_0000_0000_0000_0000_0019);
const INSTALL: Ulid = Ulid(0x0197_0000_0000_0000_0000_0000_0000_001a);
const RANGE: Ulid = Ulid(0x0197_0000_0000_0000_0000_0000_0000_001b);
const TRANSFER: Ulid = Ulid(0x0197_0000_0000_0000_0000_0000_0000_001c);
const FILL: Ulid = Ulid(0x0197_0000_0000_0000_0000_0000_0000_001d);
const STATEMENT: Ulid = Ulid(0x0197_0000_0000_0000_0000_0000_0000_001e);
const PARENT: Ulid = Ulid(0x0197_0000_0000_0000_0000_0000_0000_001f);
const SIBLING: Ulid = Ulid(0x0197_0000_0000_0000_0000_0000_0000_0020);
const ORDER: Ulid = Ulid(0x0197_0000_0000_0000_0000_0000_0000_0021);
const CLAIM: Ulid = Ulid(0x0197_0000_0000_0000_0000_0000_0000_0022);
const BUCKET: &str = "upgrade-check";
const MIRROR: &str = "upgrade-mirror";
const OBJECT: &str = "objects/sample.bin";
const BLAKE3: [u8; 32] = [0x77; 32];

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
    let samples = [
        identity_rows(),
        group_rows(),
        credential_rows(),
        object_rows(),
        upload_rows(),
        metadata_rows(),
        job_rows(),
        proof_rows(),
        delivery_rows(),
        replication_rows(),
        cleanup_rows(),
        outbox_rows(),
        checkpoint_rows(),
        timer_rows(),
        distribution_rows(),
        inventory_rows(),
        member_rows(),
        overflow_rows(),
    ]
    .concat();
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
                "{} holds `{}`, which no sample writes: until the first beta, write the file again",
                path.display(),
                kept.name
            )
        });
        assert_eq!(
            *sample,
            kept,
            "the stored bytes of `{}` differ from {}. A stored row shape, key layout or keyspace \
             changed: until the first beta, delete the file, write it again with {WRITE_SWITCH}=1 \
             and record its new digest",
            kept.name,
            path.display()
        );
    }
}

/// The credentials of the golden file were stored before they named a session: they still read
/// and open, and their session is unknown.
#[test]
fn earlier_credentials_read() {
    let text = std::fs::read_to_string(golden_path()).expect("golden file reads");
    let golden: Golden = serde_json::from_str(&text).expect("golden file decodes");
    let stored = |name: &str| {
        let kept = golden.records.iter().find(|kept| kept.name == name);
        hex::decode(&kept.expect("golden row exists").value).expect("golden row is hex")
    };
    let key = CredentialEncryptionKey::derive(&[0x33; 32]);
    let access = UserAccess::from_bytes(&stored("s3 credential")).expect("credential reads");
    assert_eq!(access.open_secret(&key).expect("opens"), "sample secret");
    let session = S3Session::from_bytes(&stored("s3 session")).expect("session reads");
    let secret = session.open_secret(&key).expect("opens");
    assert_eq!(secret, "sample session secret");
    assert_eq!((access.session, session.session), (None, None));
}

/// The node identity, the layout row, the heartbeat floor, the realm documents and the user.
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
        sample(
            "heartbeat floor",
            COMPUTE_DEPARTURE_KEYSPACE,
            HEARTBEAT_FLOOR_KEY,
            &encode_floor(3 << 32),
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
    state.clock.origins.insert(node().into(), 4);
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
        session: None,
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
        session: None,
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

/// A bucket with its creation row, and one object: its head, its version with object metadata
/// and the location of its bytes. The bucket's routing rule and placement policy differ, so a
/// swap of the two adjacent fields changes its bytes.
fn object_rows() -> Vec<Sample> {
    let bucket = BucketInfo {
        group_id: GROUP,
        created_at: at(1_790_001_000),
        created_by: USER,
        cors_configuration: None,
        storage_routing: vec![StorageRoutingRule {
            key_prefix: "raw/".to_string(),
            exact: false,
            target: RoutingTarget::Class("archive".to_string()),
        }],
        placement_policies: vec![PlacementPolicyRef {
            policy_id: POLICY,
            digest: [0x5a; 32],
        }],
        placement_policy_generation: 2,
        compression: Compression::Zstd { level: 3 },
        distribution: None,
    };
    let head = CurrentVersionPointer {
        version_id: VERSION,
        generation: 3,
        epoch: OriginalEpoch(4),
        life_id: Some(LIFE),
    };
    let mut version = BlobVersion::materialized(
        BLAKE3,
        BackendRef::node_default(),
        EncodingClass::Raw,
        at(1_790_002_000),
        USER,
        None,
    );
    version.metadata = HashMap::from([(
        "x-amz-meta-purpose".to_string(),
        "upgrade-check".to_string(),
    )]);
    version.published_by = Some(node());
    version.original_epoch = OriginalEpoch(5);
    version.generation = 6;
    version.identity = Some([0x88; 32]);
    let location = location();
    let location_key =
        BlobLocationKey::new(BLAKE3, location.format.encoding(), location.backend.clone());
    vec![
        sample(
            "bucket",
            S3_BUCKET_KEYSPACE,
            BUCKET.as_bytes(),
            &bucket.to_bytes().expect("bucket encodes"),
        ),
        sample(
            "bucket creation",
            BUCKET_CREATION_KEYSPACE,
            BUCKET.as_bytes(),
            &CREATION.to_bytes(),
        ),
        sample(
            "object head",
            BLOB_HEAD_KEYSPACE,
            &BlobHeadKey::new(BUCKET, OBJECT)
                .to_bytes()
                .expect("head key"),
            &head.to_bytes().expect("head encodes"),
        ),
        sample(
            "object version",
            BLOB_VERSIONS_KEYSPACE,
            &VersionKey::new(BUCKET, OBJECT, VERSION)
                .to_bytes()
                .expect("version key"),
            &version.to_bytes().expect("version encodes"),
        ),
        sample(
            "blob location",
            BLOB_LOCATIONS_KEYSPACE,
            &location_key.to_bytes(),
            &location.to_bytes().expect("location encodes"),
        ),
    ]
}

/// A completed multipart object's summary and part, and an open upload with one part.
fn upload_rows() -> Vec<Sample> {
    let summary = MultipartObjectSummary {
        checksum_type: MultipartChecksumType::Composite,
        part_count: 2,
        composite_hashes: HashMap::from([
            (HASH_CRC32.to_string(), vec![1, 2, 3, 4]),
            (HASH_SHA256.to_string(), vec![0x5a; 32]),
        ]),
    };
    let part = MultipartObjectPart {
        part_number: 2,
        size: 5 << 20,
        hashes: HashMap::from([
            (HASH_MD5.to_string(), vec![0x99; 16]),
            (HASH_SHA256.to_string(), vec![0x5b; 32]),
        ]),
    };
    let upload = MultipartUpload {
        upload_id: UPLOAD,
        backend: BackendRef::node_default(),
        storage_class: Some("STANDARD".to_string()),
        bucket: BUCKET.to_string(),
        key: "objects/upload.bin".to_string(),
        group_id: GROUP,
        created_by: USER,
        created_at: at(1_790_003_000),
        status: MultipartUploadStatus::Open,
        checksum_hint: Some(MultipartChecksumHint {
            algorithm: None,
            checksum_type: MultipartChecksumType::FullObject,
        }),
        metadata: HashMap::from([(
            "content-type".to_string(),
            "application/octet-stream".to_string(),
        )]),
        placement_policies: Vec::new(),
        subject_generation: 7,
        completing_since_ms: Some(8),
        backend_upload: None,
        encryption: None,
    };
    let upload_part = MultipartPart {
        part_number: 1,
        location: location(),
        created_at: at(1_790_003_100),
        backend_etag: Some("sample-etag".to_string()),
        piece: None,
    };
    vec![
        sample(
            "multipart summary",
            OBJECT_METADATA_KEYSPACE,
            &MultipartObjectKey::summary(VERSION)
                .to_bytes()
                .expect("summary key"),
            &summary.to_bytes().expect("summary encodes"),
        ),
        sample(
            "multipart part",
            OBJECT_METADATA_KEYSPACE,
            &MultipartObjectKey::part(VERSION, 2)
                .to_bytes()
                .expect("part key"),
            &part.to_bytes().expect("part encodes"),
        ),
        sample(
            "multipart owner",
            OBJECT_METADATA_KEYSPACE,
            &MultipartObjectKey::owner(VersionKey::new(BUCKET, OBJECT, VERSION))
                .to_bytes()
                .expect("owner key"),
            &[],
        ),
        sample(
            "open upload",
            UPLOAD_KEYSPACE,
            &UPLOAD.to_bytes(),
            &upload.to_bytes().expect("upload encodes"),
        ),
        sample(
            "upload part",
            UPLOAD_PART_KEYSPACE,
            &MultipartPartKey::new(UPLOAD, 1)
                .to_bytes()
                .expect("upload part key"),
            &upload_part.to_bytes().expect("upload part encodes"),
        ),
    ]
}

/// Every row the registry of one metadata document writes, named by its keyspace.
fn metadata_rows() -> Vec<Sample> {
    let path = "upgrade/check";
    let record = MetadataRegistryRecord {
        realm_id: REALM,
        group_id: GROUP,
        document_id: DOCUMENT,
        document_path: path.to_string(),
        graph_iri: MetadataRegistryRecord::graph_iri_for(DOCUMENT),
        public: true,
        permission_path: MetadataRegistryRecord::permission_path_for(&REALM, GROUP, path, DOCUMENT),
        placement: PlacementRef {
            strategy_id: STRATEGY,
            shard: 9,
        },
        holder_node_ids: vec![node()],
        created_at_ms: 1_790_004_000_000,
        updated_at_ms: 1_790_004_100_000,
        establishing_event_id: EVENT,
        last_event_id: LAST_EVENT,
    };
    registry_write_entries(&record)
        .expect("registry rows encode")
        .into_iter()
        .map(|(keyspace, key, value)| {
            let name = format!("metadata document in {keyspace}");
            sample(&name, keyspace, &key, &value)
        })
        .collect()
}

/// An execution job with a granted input and the submitter's session, its signed job spec, and a
/// workflow run that captured the same input as a remote input under its starter's session.
/// The index rows an insert of the job writes, with a dedup key, are named by their keyspace.
fn job_rows() -> Vec<Sample> {
    use aruna_core::keyspaces::{FAMILY_RECORD_KEYSPACE, JOB_KEYSPACE, WORKFLOW_RUN_KEYSPACE};
    use aruna_core::structs::execution::job::family::{
        EffectiveResources, JobAdmissionRecord, JobFamilyRecord, JobRecordEnvelope, JobRetryPolicy,
        LogicalJobSpec, SubmissionId,
    };
    use aruna_core::structs::execution::job::identity::JobId;
    use aruna_core::structs::execution::job::input::{
        CapturedInput, ExecutionSpec, InputContent, InputMode, InputSelection, InputSource,
        JobPayload,
    };
    use aruna_core::structs::execution::job::local::{JobRecord, job_record_key};
    use aruna_core::structs::execution::job::record_keys::record_key;
    use aruna_core::structs::execution::job::record_rows::to_bytes;
    use aruna_core::structs::execution::job::rows::job_insert_entries;
    use aruna_core::structs::execution::workflow_run::{
        CacheScope, PrecapturedInput, RunState, WorkflowRunRecord, run_key,
    };
    use aruna_core::structs::identity::auth::SessionRef;
    use aruna_core::structs::storage::read_grant::{GrantScope, READ_OPERATION, ReadGrant};
    use aruna_core::structs::storage::replication::VersionedObjectArn;

    let secret = iroh::SecretKey::from_bytes(&[0x22; 32]);
    let job_id = JobId::from_bytes([0x12; 16]);
    let submission_id = SubmissionId([0x13; 32]);
    let session = SessionRef {
        sid: SESSION.to_string(),
        kind: SessionKind::Portal,
        name: None,
        via: None,
    };
    let grant = ReadGrant {
        realm_id: REALM,
        issuer: node(),
        submission_id,
        user_id: USER,
        restrictions: Some(vec![restriction()]),
        scope: GrantScope::Version(VersionedObjectArn {
            realm_id: REALM,
            node_id: node(),
            bucket: BUCKET.to_string(),
            key: OBJECT.to_string(),
            version: VERSION,
        }),
        operations: vec![READ_OPERATION.to_string()],
        expires_at: 1_800_000_000,
        session: Some(session.clone()),
    };
    let input = CapturedInput {
        destination_key: "inputs/sample.bin".to_string(),
        source_node_id: node(),
        version_id: VERSION,
        content: InputContent::Blake3(BLAKE3),
        bytes: 1_024,
        policies: Vec::new(),
        source_group_id: GROUP,
        public: false,
        link: None,
        source_pin: None,
        served_by: None,
        database: None,
        releases: Vec::new(),
        releases_complete: true,
        grant: Some(grant.sign(&secret).expect("grant signs")),
    };
    let payload = ExecutionSpec {
        group_id: GROUP,
        name: Some("sample run".to_string()),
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
    };
    let resources = EffectiveResources {
        cpu_cores: 1,
        ram_bytes: 1 << 30,
        disk_bytes: 0,
        max_walltime_ms: 60_000,
        preemptible: false,
        gpus: 0,
    };
    let spec = LogicalJobSpec {
        submission_id,
        job_id,
        origin_node_id: node(),
        ingress_node_id: node(),
        realm_id: REALM,
        group_id: GROUP,
        created_by: USER,
        created_at_ms: 1_790_005_000_000,
        payload: payload.clone(),
        request_digest: [0x14; 32],
        spec_digest: [0; 32],
        resources,
        retention_ms: 60_000,
        retry: JobRetryPolicy {
            launches_per_witness: 3,
        },
        admission: JobAdmissionRecord {
            submission_id,
            request_digest: [0x14; 32],
            job_id,
            group_id: GROUP,
            admitting_node_id: node(),
            membership_generation: 0,
            resources,
            admitted_at_ms: 1_790_005_000_000,
        },
        captured_inputs: vec![input.clone()],
        input_pages: None,
        output_policies: Vec::new(),
        placement: PlacementRef {
            strategy_id: STRATEGY,
            shard: 9,
        },
        session: Some(session.clone()),
    }
    .store_digest()
    .expect("spec digest");
    let envelope = JobRecordEnvelope::sign(REALM, JobFamilyRecord::Spec(Box::new(spec)), &secret)
        .expect("spec signs");
    let run = WorkflowRunRecord {
        run_id: RUN,
        realm_id: REALM,
        group_id: GROUP,
        workflow_id: WORKFLOW,
        workflow_name: "sample workflow".to_string(),
        version: 1,
        lineage: RUN,
        state: RunState::Running,
        node_id: node(),
        created_by: USER,
        created_at_ms: 1_790_005_200_000,
        finished_at_ms: None,
        error: None,
        values_json: "{}".to_string(),
        inputs_json: None,
        output: None,
        outputs: Vec::new(),
        provenance_crate: false,
        provenance_document_id: None,
        provenance_status: None,
        last_event_seq: 1,
        local_only: false,
        origin: None,
        parent_job_id: None,
        claim_token_digest: None,
        attempts: 1,
        steps: Vec::new(),
        resumes_run_id: None,
        repeats_run_id: None,
        cache_scope: CacheScope::Group,
        placement_site: None,
        protected: false,
        started_at_ms: Some(1_790_005_210_000),
        secrets: Default::default(),
        path_restrictions: Some(vec![restriction()]),
        captured_remote: vec![PrecapturedInput {
            pin_node_id: node(),
            pin_bucket: BUCKET.to_string(),
            pin_key: OBJECT.to_string(),
            pin_version_id: VERSION,
            resolved: InputSelection {
                source: InputSource::S3 {
                    bucket: BUCKET.to_string(),
                    key: OBJECT.to_string(),
                    version_id: Some(VERSION.to_string()),
                },
                source_node_id: Some(node()),
                dest_key: "inputs/sample.bin".to_string(),
                mode: InputMode::Snapshot,
                container_path: None,
                name: None,
                description: None,
            },
            captured: input.clone(),
        }],
        directory_pins: Vec::new(),
        directory_roots: Vec::new(),
        used_tools: Vec::new(),
        limits: None,
        automation: None,
        applet: None,
        session: Some(session.clone()),
        storage_rules: vec![PlacementPolicyRef {
            policy_id: POLICY,
            digest: [0x5a; 32],
        }],
        task_bucket: Some("runs-sample".to_string()),
    };
    let created_at = 1_790_005_100_000;
    let mut record = JobRecord::new(
        job_id,
        JobPayload::Execution(payload),
        USER,
        node(),
        created_at,
        created_at,
        None,
    );
    record.captured_inputs = vec![input];
    record.session = Some(session);
    let mut indexed = record.clone();
    indexed.dedup_key = Some(b"sample-dedup".to_vec());
    indexed.plan_digest = Some([0x15; 32]);
    let index_rows = job_insert_entries(&indexed)
        .expect("job index rows encode")
        .into_iter()
        .filter(|(keyspace, ..)| *keyspace != JOB_KEYSPACE)
        .map(|(keyspace, key, value)| {
            let name = format!("execution job in {keyspace}");
            sample(&name, keyspace, &key, &value)
        });
    let mut rows = vec![
        sample(
            "execution job",
            JOB_KEYSPACE,
            &job_record_key(job_id),
            &record.to_bytes().expect("job encodes"),
        ),
        sample(
            "job spec",
            FAMILY_RECORD_KEYSPACE,
            &record_key(&envelope.key()),
            &to_bytes(&envelope).expect("job spec encodes"),
        ),
        sample(
            "workflow run",
            WORKFLOW_RUN_KEYSPACE,
            &run_key(RUN),
            &run.to_bytes().expect("run encodes"),
        ),
    ];
    rows.extend(index_rows);
    rows
}

/// The proof pages of a linked file: an ETag, a page of block hashes, and a changed file.
fn proof_rows() -> Vec<Sample> {
    let pages = [
        (
            "file proof etag",
            0,
            FileProof::ETag("\"upgrade-check\"".to_string()),
        ),
        (
            "file proof blocks",
            1,
            FileProof::Blocks(vec![[0x3c; 32], [0x3d; 32]]),
        ),
        ("file proof changed", 0, FileProof::Changed),
    ];
    let id = proof_id(&location());
    let row = |(name, page, proof): (&str, u64, FileProof)| {
        let value = proof.to_bytes().expect("proof encodes");
        sample(name, FILE_PROOF_KEYSPACE, &proof_key(id, page), &value)
    };
    pages.into_iter().map(row).collect()
}

/// The delivery row of a run whose final copy two holders of its group's records still lack.
fn delivery_rows() -> Vec<Sample> {
    use aruna_core::keyspaces::RUN_DELIVERY_KEYSPACE;
    use aruna_core::structs::execution::workflow_run::{encode_owed, run_key};

    let other = iroh::SecretKey::from_bytes(&[0x23; 32]).public();
    let value = encode_owed(1, &[node(), other].into());
    let (name, key) = ("workflow run delivery", run_key(RUN));
    vec![sample(name, RUN_DELIVERY_KEYSPACE, &key, &value)]
}

/// A queued replication job and a live obligation for one version, both rows of a sync
/// relationship, and the repair row that mirrors the relationship on its target.
fn replication_rows() -> Vec<Sample> {
    use aruna_core::keyspaces::{RELATIONSHIP_IN_KEYSPACE, RELATIONSHIP_OUT_KEYSPACE};
    use aruna_core::structs::storage::mirror_repair::{
        SyncMirrorIntent, SyncMirrorRecord, repair_entry,
    };
    use aruna_core::structs::storage::replication::ArunaArn;
    use aruna_core::structs::storage::replication_queue::{
        BlobJobRecord, LiveObligationRecord, LiveReplicationContinuation, MemberTarget,
        ReferenceAdvance, ReplicateScopeInput, ReplicateScopeTarget, ReplicationMode, SyncOrigin,
        blob_job_entry, live_obligation_entry,
    };
    use aruna_core::structs::sync_relationship::sync_relationship_key;

    let upstream = ArunaArn::s3_bucket(REALM, peer(), MIRROR).expect("upstream arn");
    let origin = SyncOrigin {
        relationship_id: RELATIONSHIP,
        hop_count: 1,
    };
    let advance = ReferenceAdvance {
        generation: 2,
        predecessor: LAST_EVENT,
    };
    let input = ReplicateScopeInput {
        bucket: BUCKET.to_string(),
        target: ReplicateScopeTarget::Version {
            key: OBJECT.to_string(),
            version_id: VERSION,
        },
        target_node_id: peer(),
        auth_context: auth_context(),
        replicate_delete_markers: true,
        mode: ReplicationMode::Live,
    };
    let mut job = BlobJobRecord::new_relationship(
        input,
        Some(false),
        RELATIONSHIP,
        1_790_006_000_000,
        QUEUED,
    )
    .with_origin(Some(origin.clone()))
    .with_sources(vec![upstream.clone()])
    .with_writer_auth(auth_context())
    .with_reference_advance(advance)
    .with_member(MemberTarget {
        set_id: GROUP,
        member_id: MEMBER,
    });
    job.attempts = 3;
    job.last_error = Some("sample replication error".to_string());
    job.enqueued_at_ms = 1_790_005_900_000;
    let mut obligation = LiveObligationRecord::new(
        node(),
        auth_context(),
        BUCKET.to_string(),
        OBJECT.to_string(),
        VERSION,
        false,
    )
    .with_origin(Some(origin))
    .with_sources(vec![upstream])
    .with_reference_advance(advance);
    obligation.continuation = Some(LiveReplicationContinuation {
        relationship_after: Some(vec![0x31; 4]),
        relationships_complete: false,
        members_done: true,
    });
    let mut repair = SyncMirrorRecord::new(
        relationship(),
        SyncMirrorIntent::Reconcile,
        1_790_006_100_000,
    );
    repair.attempts = 2;
    repair.last_error = Some("sample mirror error".to_string());
    repair.rollback = true;
    let (job_space, job_key, job_value) = blob_job_entry(&job).expect("job encodes");
    let (live_space, live_key, live_value) =
        live_obligation_entry(&obligation).expect("obligation encodes");
    let (repair_space, repair_key, repair_value) = repair_entry(repair).expect("repair encodes");
    let value = relationship().to_bytes().expect("relationship encodes");
    vec![
        sample("replication job", job_space, &job_key, &job_value),
        sample("live obligation", live_space, &live_key, &live_value),
        sample(
            "outgoing sync relationship",
            RELATIONSHIP_OUT_KEYSPACE,
            &sync_relationship_key(BUCKET, RELATIONSHIP),
            &value,
        ),
        sample(
            "incoming sync relationship",
            RELATIONSHIP_IN_KEYSPACE,
            &sync_relationship_key(MIRROR, RELATIONSHIP),
            &value,
        ),
        sample(
            "sync mirror repair",
            repair_space,
            &repair_key,
            &repair_value,
        ),
    ]
}

/// One cleanup queue row per kind of work, a reclaim candidate, and an old copy an encryption
/// transition waits to see removed.
fn cleanup_rows() -> Vec<Sample> {
    use aruna_core::keyspaces::{
        BLOB_CLEANUP_KEYSPACE, BLOB_RECLAIM_KEYSPACE, TRANSITION_CLEANUP_KEYSPACE,
    };
    use aruna_core::structs::storage::backend_import::{
        ObjectIfMatch, WriteIntent, WritePrecondition,
    };
    use aruna_core::structs::storage::blob::{BlobCleanupWork, WriteOwner};
    use aruna_core::structs::storage::cleanup::{ReclaimCandidate, ReclaimCandidateKey};
    use aruna_core::structs::storage::transition::cleanup_key;

    let intent = WriteIntent {
        key: OBJECT.to_string(),
        version_id: VERSION,
        backend: BackendRef::node_default(),
        created_by: USER,
        written: Some(BLAKE3),
        mover: Some(1_790_007_000_000),
        condition: WritePrecondition {
            create_only: true,
            if_match: Some(ObjectIfMatch::Strong("sample-etag".to_string())),
        },
        refused: true,
    };
    let works = [
        (
            "blob cleanup delete",
            BlobCleanupWork::DeleteBlob {
                location: location(),
            },
        ),
        (
            "blob cleanup register",
            BlobCleanupWork::RegisterDht {
                blake3: BLAKE3,
                realm_id: REALM,
                ttl_ms: 60_000,
            },
        ),
        (
            "blob cleanup reconcile write",
            BlobCleanupWork::ReconcileWrite {
                location: location(),
                owner: WriteOwner::CompletedUpload {
                    upload_id: UPLOAD,
                    blake3: BLAKE3,
                    realm_id: REALM,
                    ttl_ms: 60_000,
                    announce: true,
                },
            },
        ),
        (
            "blob cleanup reconcile reservation",
            BlobCleanupWork::ReconcileReservation {
                location: location(),
            },
        ),
        (
            "blob cleanup release renamed",
            BlobCleanupWork::ReleaseRenamed {
                location: location(),
                import_id: IMPORT,
                version_id: VERSION,
                version: "sample-renamed-version".to_string(),
            },
        ),
        (
            "blob cleanup drop trail",
            BlobCleanupWork::DropTrail {
                group_id: GROUP,
                bucket: Some(BUCKET.to_string()),
                incarnation: 7,
            },
        ),
        (
            "blob cleanup drop claims",
            BlobCleanupWork::DropClaims { import_id: IMPORT },
        ),
        (
            "blob cleanup release planned",
            BlobCleanupWork::ReleasePlanned {
                job_id: ATTEMPT,
                location: location(),
                import_id: IMPORT,
                version_id: VERSION,
                version: "sample-planned-version".to_string(),
            },
        ),
        (
            "blob cleanup settle upload",
            BlobCleanupWork::SettleUpload {
                attempt: ATTEMPT,
                location: location(),
                upload_id: "sample-provider-upload".to_string(),
                since_ms: 1_790_007_100_000,
            },
        ),
        (
            "blob cleanup settle move",
            BlobCleanupWork::SettleMove {
                version: VersionKey::new(BUCKET, OBJECT, VERSION),
                intents: vec![(b"sample-intent-row".to_vec(), intent)],
            },
        ),
        (
            "blob cleanup drop rows",
            BlobCleanupWork::DropRows {
                key_space: BLOB_RECLAIM_KEYSPACE.to_string(),
                prefix: vec![0x42; 4],
            },
        ),
    ];
    let location = location();
    let candidate = ReclaimCandidateKey::new(location.backend.clone(), EncodingClass::Raw, BLAKE3);
    let reclaim = ReclaimCandidate {
        enqueued_at: at(1_790_007_200),
    };
    let copy = BlobLocationKey::new(BLAKE3, location.format.encoding(), location.backend);
    let mut rows: Vec<Sample> = works
        .into_iter()
        .map(|(name, work)| {
            let value = work.to_bytes().expect("cleanup work encodes");
            sample(name, BLOB_CLEANUP_KEYSPACE, &CLEANUP.to_bytes(), &value)
        })
        .collect();
    rows.push(sample(
        "reclaim candidate",
        BLOB_RECLAIM_KEYSPACE,
        &candidate.to_bytes(),
        &reclaim.to_bytes().expect("candidate encodes"),
    ));
    rows.push(sample(
        "transition cleanup",
        TRANSITION_CLEANUP_KEYSPACE,
        &cleanup_key(BUCKET, &copy.to_bytes()),
        &[],
    ));
    rows
}

/// The outbox rows of a notification, a watch event, a job family record and a plugin event,
/// with the journal rows of that plugin event.
fn outbox_rows() -> Vec<Sample> {
    use aruna_core::keyspaces::{FAMILY_OUTBOX_KEYSPACE, PLUGIN_OUTBOX_KEYSPACE};
    use aruna_core::plugin_runs::{
        ForwardRow, SourceEvent, SourceKind, journal_entries, outbox_key,
    };
    use aruna_core::storage_entries::outbox_write_entry;
    use aruna_core::structs::execution::job::family::{
        JobFamilyId, JobRecordKey, JobRecordKind, SubmissionId,
    };
    use aruna_core::structs::execution::job::record_keys::record_key;
    use aruna_core::structs::execution::job::record_rows::{OutboxEntry, to_bytes};
    use aruna_core::structs::execution::notification::{
        NotificationClass, NotificationKind, NotificationRecord, new_outbox_record,
    };
    use aruna_core::structs::execution::notification_watch::{
        QueuedWatchEvent, WatchAuthorizationBinding, WatchEvent, WatchEventDetail, WatchEventKind,
        WatchRetry,
    };

    let notice = NotificationRecord {
        notification_id: NOTICE,
        recipient: USER,
        class: NotificationClass::Direct,
        kind: NotificationKind::SyncFailed {
            path: format!("data/{GROUP}/{BUCKET}"),
            group_id: GROUP,
            node_id: node(),
            bucket: BUCKET.to_string(),
            relationship_id: RELATIONSHIP,
            error: "sample sync error".to_string(),
            actor_user_id: ALIAS,
        },
        created_at_ms: 1_790_008_000_000,
        read_at_ms: Some(1_790_008_100_000),
        watch_authorization: Some(WatchAuthorizationBinding {
            token_hash: "ab".repeat(32),
            expires_at_secs: 1_800_000_000,
            path_restrictions: Some(vec![restriction()]),
            watch_path_prefix: format!("data/{GROUP}/"),
        }),
    };
    let (notice_space, notice_key, notice_value) =
        outbox_write_entry(&new_outbox_record(OUTBOX, notice)).expect("notice encodes");
    let queued = QueuedWatchEvent {
        event: WatchEvent {
            event_id: EVENT,
            realm_id: REALM,
            kind: WatchEventKind::DataUploaded,
            path: format!("data/{GROUP}/{BUCKET}/{OBJECT}"),
            actor: USER,
            occurred_at_ms: 1_790_008_200_000,
            detail: WatchEventDetail::DataUploaded {
                group_id: GROUP,
                node_id: node(),
                bucket: BUCKET.to_string(),
                key: OBJECT.to_string(),
                size_bytes: 1_024,
            },
        },
        retry: Some(WatchRetry {
            due_at_ms: 1_790_008_300_000,
            attempts: 2,
            holders: Some(vec![peer()]),
        }),
    };
    let (watch_space, watch_key, watch_value) = queued.entry().expect("watch event encodes");
    let record = JobRecordKey {
        family: JobFamilyId {
            submission_id: SubmissionId([0x13; 32]),
            request_digest: [0x14; 32],
        },
        kind: JobRecordKind::Spec,
        subject: [0x12; 32],
        sequence: 0,
    };
    let entry = OutboxEntry {
        queued_at_ms: 1_790_008_400_000,
        delivered: vec![peer()],
        next_holder: 1,
        rejections: 1,
    };
    let event = SourceEvent {
        kind: SourceKind::DataUploaded,
        group_id: GROUP,
        path: format!("/{REALM}/g/{GROUP}/data/{BUCKET}/{OBJECT}"),
        resource: OBJECT.to_string(),
        revision: VERSION.to_string(),
        source: format!("data_uploaded/{BUCKET}/{OBJECT}/{VERSION}"),
        anchor_ms: 1_790_008_500_000,
        journaled_ms: 1_790_008_500_100,
        actor: Some(USER),
    };
    let journal = journal_entries(&event).expect("journal rows encode");
    let forward = ForwardRow {
        install_id: INSTALL,
        revision: 4,
        event,
        queued_ms: 1_790_008_600_000,
    };
    let names = [
        "plugin event journal",
        "plugin event pending",
        "plugin event automation",
        "plugin event source",
    ];
    assert_eq!(journal.len(), names.len(), "one name per journal row");
    let mut rows = vec![
        sample(
            "notification outbox",
            notice_space,
            &notice_key,
            &notice_value,
        ),
        sample("watch event outbox", watch_space, &watch_key, &watch_value),
        sample(
            "job family outbox",
            FAMILY_OUTBOX_KEYSPACE,
            &record_key(&record),
            &to_bytes(&entry).expect("outbox entry encodes"),
        ),
        sample(
            "plugin event outbox",
            PLUGIN_OUTBOX_KEYSPACE,
            &outbox_key(INSTALL, &journal[1].1),
            &postcard::to_allocvec(&forward).expect("forward row encodes"),
        ),
    ];
    for (name, (space, key, value)) in names.into_iter().zip(&journal) {
        rows.push(sample(name, space, key, value));
    }
    rows
}

/// The checkpoints of a staging job and one of its lanes, a storage purge checkpoint, and a
/// workflow run log page with its head.
fn checkpoint_rows() -> Vec<Sample> {
    use std::collections::BTreeMap;

    use aruna_core::keyspaces::{
        PURGE_CHECKPOINT_KEYSPACE, RUN_LOG_KEYSPACE, STAGING_STATE_KEYSPACE,
    };
    use aruna_core::staging_checkpoint::checkpoint_key;
    use aruna_core::structs::checksum::ChecksumAlgorithm;
    use aruna_core::structs::execution::job::identity::JobId;
    use aruna_core::structs::execution::job::input::{
        ManifestRead, StagingJobCheckpoint, StagingJobError, StagingJobPhase, StagingWalk,
        TableRead,
    };
    use aruna_core::structs::execution::source_access::{
        DigestOrigin, DigestScope, ListCursor, SourceDigest, SourceMetadata,
    };
    use aruna_core::structs::execution::workflow_run::{
        LogHead, decode_page, encode_page, head_key, page_key,
    };
    use aruna_core::structs::storage::storage_purge::StoragePurgeCheckpoint;

    let job_id = JobId::from_bytes([0x12; 16]);
    let observed = SourceMetadata {
        content_length: 4_096,
        content_type: Some("text/plain".to_string()),
        etag: Some("\"sample-manifest\"".to_string()),
        last_modified: Some(at(1_790_009_000)),
        source_version: Some("sample-source-version".to_string()),
        digests: BTreeMap::from([(
            ChecksumAlgorithm::Md5,
            SourceDigest {
                digest: vec![0xcd; 16],
                scope: DigestScope::FullObject,
                origin: DigestOrigin::Manifest,
            },
        )]),
    };
    let checkpoint = StagingJobCheckpoint {
        phase: StagingJobPhase::Downloading,
        flat: Some(true),
        items_done: 1,
        prefixes_done: 2,
        walk: Some(StagingWalk {
            source_path: "raw/".to_string(),
            target_prefix: "imported/".to_string(),
            cursor: Some(ListCursor::After("raw/a.bin".to_string())),
            queue_row: Some(3),
            from: Some("imported/m".to_string()),
        }),
        manifest: Some(ManifestRead {
            source_path: "raw/MANIFEST".to_string(),
            offset: 512,
            observation: Some(observed.clone()),
        }),
        table: Some(Box::new(TableRead {
            offset: 256,
            observation: Some(observed),
            version_id: Some(VERSION),
            columns: Some(vec!["key".to_string()]),
            gzip: Some(false),
            done: false,
        })),
        queue_head: 4,
        queue_tail: 6,
        items_current: 7,
        items_succeeded: 5,
        items_failed: 1,
        items_total: Some(9),
        bytes_current: 1_024,
        bytes_total: Some(4_096),
        bytes_discovered: 8_192,
        current_path: Some("raw/b.bin".to_string()),
        errors: vec![StagingJobError {
            source_path: "raw/c.bin".to_string(),
            target_key: "imported/c.bin".to_string(),
            error: "sample staging error".to_string(),
        }],
    };
    let mut lane = checkpoint.clone();
    lane.items_current = 3;
    let purge = StoragePurgeCheckpoint {
        initial_versions: 10,
        initial_multipart_uploads: 2,
        batches_completed: 3,
    };
    let page = decode_page(
        concat!(
            r#"{"entries":[{"entry":"begin","run_start_json":{"run":"sample"}},"#,
            r#"{"entry":"change","seq":1,"change_json":{"state":"running"}}]}"#,
        )
        .as_bytes(),
    )
    .expect("run log page decodes");
    let head = LogHead {
        pages: 1,
        entries: 2,
        last_seq: Some(1),
        begun: true,
    };
    vec![
        sample(
            "staging checkpoint",
            STAGING_STATE_KEYSPACE,
            &checkpoint_key(job_id, None),
            &postcard::to_allocvec(&checkpoint).expect("checkpoint encodes"),
        ),
        sample(
            "staging lane checkpoint",
            STAGING_STATE_KEYSPACE,
            &checkpoint_key(job_id, Some(2)),
            &postcard::to_allocvec(&lane).expect("lane checkpoint encodes"),
        ),
        sample(
            "storage purge checkpoint",
            PURGE_CHECKPOINT_KEYSPACE,
            &job_id.to_bytes(),
            &purge.to_bytes().expect("purge checkpoint encodes"),
        ),
        sample(
            "run log page",
            RUN_LOG_KEYSPACE,
            &page_key(RUN, 0),
            &encode_page(&page).expect("run log page encodes"),
        ),
        sample(
            "run log head",
            RUN_LOG_KEYSPACE,
            &head_key(RUN),
            &head.to_bytes().expect("run log head encodes"),
        ),
    ]
}

/// A persisted timer of a unit task and one of a task with fields, which differ in their keys.
fn timer_rows() -> Vec<Sample> {
    use aruna_core::keyspaces::TASK_TIMER_KEYSPACE;
    use aruna_core::task::{PersistedTaskTimer, TaskKey};

    let timers = [
        ("replication drain timer", TaskKey::DrainReplicationQueue),
        (
            "promote pending timer",
            TaskKey::PromotePending {
                bucket_id: GROUP,
                generation: 2,
            },
        ),
    ];
    let row = |(name, key): (&str, TaskKey)| {
        let timer = PersistedTaskTimer {
            key,
            due_unix_millis: 1_790_009_500_000,
            admission: 5,
        };
        let value = postcard::to_allocvec(&timer).expect("timer encodes");
        let key = timer.key.storage_key().expect("timer key encodes");
        sample(name, TASK_TIMER_KEYSPACE, &key, &value)
    };
    timers.into_iter().map(row).collect()
}

/// The record of a distributed bucket with its publisher index and markers, a parked snapshot
/// with its index row, and the fence and purge cursors a member keeps for the set.
fn distribution_rows() -> Vec<Sample> {
    use std::collections::BTreeMap;

    use aruna_core::admin_documents::{
        AdminDocumentClock, AdminDocumentEvent, AdminDocumentOperation,
    };
    use aruna_core::keyspaces::{
        CATCH_UP_KEYSPACE, DISTRIBUTION_FENCE_KEYSPACE, DISTRIBUTION_KEYSPACE,
        DISTRIBUTION_LIFECYCLE_KEYSPACE, DISTRIBUTION_PARKED_KEYSPACE,
        DISTRIBUTION_PUBLISHER_KEYSPACE, DISTRIBUTION_PURGE_KEYSPACE, PARKED_INDEX_KEYSPACE,
    };
    use aruna_core::structs::identity::identifier::{
        IdentifierParser, IdentifierRule, IdentifierTarget,
    };
    use aruna_core::structs::storage::bucket_metadata::BucketMetadata;
    use aruna_core::structs::storage::distribution::fence::{
        ClearCursor, LocalFence, PurgeCursor, RangeFence,
    };
    use aruna_core::structs::storage::distribution::parking::ParkedEntry;
    use aruna_core::structs::storage::distribution::request::TransferRole;
    use aruna_core::structs::storage::distribution::snapshot::{
        Deletion, DistributionSnapshot, DistributionView, Lifecycle, OpenTransfer, RangeFill,
        SignedSnapshot, Tombstone,
    };
    use aruna_core::structs::storage::distribution::split::RetiredRange;
    use aruna_core::structs::storage::distribution::statement::{Statement, StatementKind};
    use aruna_core::structs::storage::distribution::{
        DataStrategy, DistributionConfig, DistributionMember, DistributionSettings, MemberState,
        MetadataCoverage, RangeBehaviour, SetPhase, publisher_key,
    };

    let secret = iroh::SecretKey::from_bytes(&[0x22; 32]);
    let root = set_root();
    let set_id = root.set_id();
    let statement = Statement {
        realm_id: REALM,
        set_id,
        statement_id: STATEMENT,
        member_id: MEMBER,
        incarnation: 9,
        intent: [0x5c; 32],
        kind: StatementKind::TransferFenced {
            transfer_id: TRANSFER,
            range_id: RANGE,
            epoch: 4,
            next_epoch: 5,
            watermark: vec![0x5d; 4],
            import_cursor: Some(vec![0x01]),
            refresh_cursor: Some(vec![0x02]),
            open_uploads: 1,
        },
    };
    let metadata = BucketMetadata {
        database: true,
        parser: Some(IdentifierParser {
            rules: vec![IdentifierRule {
                name: "BioSample".to_string(),
                pattern: "(?P<id>SAMN[0-9]+)".to_string(),
                target: IdentifierTarget::Key,
                url_template: "https://example.org/{id}".to_string(),
            }],
        }),
        dataset: Some(DOCUMENT),
    };
    let snapshot = DistributionSnapshot {
        root,
        number: 2,
        previous: Some([0x5e; 32]),
        phase: SetPhase::Active,
        config: DistributionConfig {
            bucket: BUCKET.to_string(),
            owner_group: GROUP,
            node_set: Some(PlacementPolicyRef {
                policy_id: POLICY,
                digest: [0x5a; 32],
            }),
            members: vec![DistributionMember {
                member_id: MEMBER,
                node_id: node(),
                incarnation: Some(9),
                state: MemberState::Ready,
                coverage: MetadataCoverage::All,
                strategy: DataStrategy::CacheOnUse,
                range_behaviour: Some(RangeBehaviour::ServeAndFill),
                intent: [0x5c; 32],
            }],
            ranges: vec![key_range()],
            settings: DistributionSettings {
                refresh_secs: Some(3_600),
                range_behaviour: Some(RangeBehaviour::FillFirst),
                search_index: true,
                public: true,
                split_objects: Some(1_000_000),
                split_bytes: Some(1 << 40),
                metadata: Some(Box::new(metadata)),
            },
        },
        lifecycle: Lifecycle {
            transfers: vec![OpenTransfer {
                transfer_id: TRANSFER,
                range_id: RANGE,
                from: MEMBER,
                to: SIBLING,
                epoch: 4,
                role: TransferRole::Replica,
                fenced: Some([0x5f; 32]),
                completed: Some([0x60; 32]),
            }],
            deletion: Some(Deletion {
                members: vec![(MEMBER, 9)],
                fenced: vec![MEMBER],
                committed: true,
            }),
            fills: vec![RangeFill {
                fill_id: FILL,
                range_id: RANGE,
                member_id: MEMBER,
                admitted: true,
            }],
        },
        statements: vec![statement.sign(&secret)],
        tombstones: vec![Tombstone {
            member_id: MEMBER,
            incarnation: 8,
        }],
        admin_number: 1,
        retired: vec![RetiredRange {
            range_id: PARENT,
            lineage: Some(SIBLING),
            split_key: "m".to_string(),
            lower_id: RANGE,
            upper_id: SIBLING,
        }],
    };
    let mut other = snapshot.clone();
    other.admin_number = 2;
    let head = SignedSnapshot::sign(snapshot, REALM, &secret).expect("snapshot signs");
    let conflict = SignedSnapshot::sign(other, REALM, &secret).expect("conflict signs");
    let revision = head.snapshot.revision();
    let event = |signed: &SignedSnapshot, seq: u64| AdminDocumentEvent {
        event_id: EVENT,
        target: AdminDocumentTarget::Distribution {
            realm_id: REALM,
            set_id,
        },
        origin_node_id: node(),
        origin_seq: seq,
        observed: AdminDocumentClock {
            origins: BTreeMap::from([(node().into(), seq - 1)]),
        },
        known_clocks: None,
        actor: actor(),
        op: AdminDocumentOperation::DistributionPublished {
            snapshot: Box::new(signed.clone()),
        },
    };
    let parked = ParkedEntry {
        head: event(&head, 3),
        conflict: Some(event(&conflict, 4)),
    };
    let view = DistributionView {
        head,
        conflict: Some(conflict),
    };
    let fence = LocalFence {
        ranges: vec![RangeFence {
            range_id: RANGE,
            transfer_id: TRANSFER,
            epoch: 4,
            since_ms: 1_790_010_000_000,
            uploads_open: true,
        }],
        deletion: Some([0x61; 32]),
        closed: true,
        copies: vec![(RANGE, 2)],
    };
    let purge = PurgeCursor {
        uploads_done: true,
        after: Some(vec![0x62; 4]),
        done: false,
    };
    let clear = ClearCursor {
        step: 2,
        after: Some(vec![0x63; 4]),
    };
    let set_key = set_id.to_bytes();
    let publisher = publisher_key(&node(), set_id);
    vec![
        sample(
            "distribution record",
            DISTRIBUTION_KEYSPACE,
            &set_key,
            &view.to_bytes().expect("record encodes"),
        ),
        sample(
            "distribution publisher",
            DISTRIBUTION_PUBLISHER_KEYSPACE,
            &publisher,
            &postcard::to_allocvec(&revision).expect("revision encodes"),
        ),
        sample("distribution catch up", CATCH_UP_KEYSPACE, &set_key, &[]),
        sample(
            "distribution lifecycle",
            DISTRIBUTION_LIFECYCLE_KEYSPACE,
            &set_key,
            &[],
        ),
        waiting_row(),
        sample(
            "parked distribution",
            DISTRIBUTION_PARKED_KEYSPACE,
            &publisher,
            &postcard::to_allocvec(&parked).expect("parked snapshot encodes"),
        ),
        sample(
            "parked distribution index",
            PARKED_INDEX_KEYSPACE,
            &publisher,
            &parked.number().to_be_bytes(),
        ),
        sample(
            "distribution fence",
            DISTRIBUTION_FENCE_KEYSPACE,
            &LocalFence::key(set_id),
            &fence.to_bytes().expect("fence encodes"),
        ),
        sample(
            "distribution purge cursor",
            DISTRIBUTION_PURGE_KEYSPACE,
            &PurgeCursor::key(set_id, RANGE),
            &purge.to_bytes().expect("purge cursor encodes"),
        ),
        sample(
            "distribution clear cursor",
            DISTRIBUTION_PURGE_KEYSPACE,
            &ClearCursor::key(set_id),
            &clear.to_bytes().expect("clear cursor encodes"),
        ),
    ]
}

/// The inventory, index and search rows of one key of a distributed bucket, and the range
/// index, accounting, counter and key sample rows of its range.
fn inventory_rows() -> Vec<Sample> {
    use aruna_core::keyspaces::{
        CONTENT_INDEX_KEYSPACE, INVENTORY_KEYSPACE, KEY_SAMPLE_KEYSPACE, RANGE_ACCOUNT_KEYSPACE,
        RANGE_COUNTER_KEYSPACE, RANGE_INDEX_KEYSPACE, SEARCH_FEED_KEYSPACE, SEARCH_INDEX_KEYSPACE,
        UPLOAD_INVENTORY_KEYSPACE, VERSION_INDEX_KEYSPACE,
    };
    use aruna_core::structs::storage::distribution::accounting::{
        Charge, Cursor, RangeAccount, RangeCounters, RangeSlot, Rebuild, SampleEntry, account_key,
        generation_key, pending_key, refill_key, sample_count_key, slot_key,
    };
    use aruna_core::structs::storage::distribution::inventory::{
        HeadEntry, IndexEntry, VersionEntry, content_key, head_position, index_key,
        upload_position, version_position,
    };
    use aruna_core::structs::storage::distribution::search::{IndexState, feed_value};

    let set_id = set_root().set_id();
    let range = key_range();
    let entry = VersionEntry {
        marker: false,
        size: 1_024,
        referenced: true,
        identity: Some(BLAKE3),
        pending: true,
        searchable: true,
    };
    let head = HeadEntry {
        version_id: VERSION,
        epoch: OriginalEpoch(4),
        generation: 6,
        version: entry,
    };
    let head_key = head_position(set_id, OBJECT);
    let position = version_position(set_id, OBJECT, OriginalEpoch(4), 6, VERSION);
    let index = IndexEntry {
        position: position.clone(),
        version: entry,
    };
    let building = IndexState::Building {
        generation: 2,
        cursor: Some(head_key.clone()),
    };
    let ready = IndexState::Ready { generation: 1 };
    let slot = RangeSlot {
        range_id: RANGE,
        lower: range.lower.clone(),
    };
    let account = RangeAccount {
        lower: range.lower,
        upper: range.upper.clone(),
        charge: Charge::Child {
            parent: PARENT,
            sibling: SIBLING,
            frozen: 3,
        },
        rebuild: Some(Rebuild {
            generation: 2,
            versions: Cursor::At(position.clone()),
            uploads: Cursor::End,
        }),
    };
    let counters = RangeCounters {
        objects: 1,
        current_bytes: 2,
        versions: 3,
        delete_markers: 4,
        logical_bytes: 5,
        referenced_bytes: 6,
        open_uploads: 7,
        sampled: 8,
        max_epoch: OriginalEpoch(4),
    };
    let counted = counters.to_bytes().expect("range counters encode");
    let account_row = account_key(set_id, RANGE);
    vec![
        sample(
            "inventory head",
            INVENTORY_KEYSPACE,
            &head_key,
            &head.to_bytes().expect("head entry encodes"),
        ),
        sample(
            "inventory version",
            INVENTORY_KEYSPACE,
            &position,
            &entry.to_bytes().expect("version entry encodes"),
        ),
        sample(
            "version index",
            VERSION_INDEX_KEYSPACE,
            &index_key(set_id, VERSION),
            &index.to_bytes().expect("index entry encodes"),
        ),
        sample(
            "content index",
            CONTENT_INDEX_KEYSPACE,
            &content_key(set_id, &BLAKE3, VERSION),
            &[],
        ),
        sample(
            "upload inventory",
            UPLOAD_INVENTORY_KEYSPACE,
            &upload_position(set_id, OBJECT, UPLOAD),
            &[],
        ),
        sample(
            "search feed",
            SEARCH_FEED_KEYSPACE,
            &head_key,
            &feed_value(Some(&head)).expect("feed row encodes"),
        ),
        sample(
            "search index building",
            SEARCH_INDEX_KEYSPACE,
            &account_row,
            &building.to_bytes().expect("index state encodes"),
        ),
        sample(
            "search index ready",
            SEARCH_INDEX_KEYSPACE,
            &account_row,
            &ready.to_bytes().expect("index state encodes"),
        ),
        sample(
            "range slot",
            RANGE_INDEX_KEYSPACE,
            &slot_key(set_id, range.upper.as_deref()),
            &slot.to_bytes().expect("range slot encodes"),
        ),
        sample(
            "range account",
            RANGE_ACCOUNT_KEYSPACE,
            &account_row,
            &account.to_bytes().expect("range account encodes"),
        ),
        sample(
            "range counters",
            RANGE_COUNTER_KEYSPACE,
            &generation_key(set_id, RANGE, 2),
            &counted,
        ),
        sample(
            "range pending counters",
            RANGE_COUNTER_KEYSPACE,
            &pending_key(set_id, RANGE),
            &counted,
        ),
        sample(
            "range sample count",
            RANGE_COUNTER_KEYSPACE,
            &sample_count_key(set_id, RANGE),
            &counted,
        ),
        sample(
            "key sample",
            KEY_SAMPLE_KEYSPACE,
            &SampleEntry::of_key(OBJECT).row_key(set_id, RANGE),
            &[],
        ),
        sample(
            "key sample cursor",
            KEY_SAMPLE_KEYSPACE,
            &refill_key(set_id, RANGE),
            &postcard::to_allocvec(&Cursor::At(head_key.clone())).expect("cursor encodes"),
        ),
    ]
}

/// What a member keeps for a distributed bucket: a bootstrap cursor, kept copies with their
/// cache rows and fill claims, a source root, and its capacity reservations.
fn member_rows() -> Vec<Sample> {
    use std::collections::BTreeMap;

    use aruna_core::keyspaces::{
        ATTACHMENT_KEYSPACE, BOOTSTRAP_KEYSPACE, CACHE_ENTRY_KEYSPACE, CACHE_ORDER_KEYSPACE,
        CAPACITY_RESERVATION_KEYSPACE, FILL_CLAIM_KEYSPACE, ROOT_RECORD_KEYSPACE,
        SOURCE_ROOT_KEYSPACE,
    };
    use aruna_core::structs::execution::source_connector::SourceConnectorKind;
    use aruna_core::structs::storage::distribution::accounting::account_key;
    use aruna_core::structs::storage::distribution::bootstrap::{BootstrapCursor, bootstrap_key};
    use aruna_core::structs::storage::distribution::capacity::MemberReservation;
    use aruna_core::structs::storage::distribution::on_use::{
        Attachment, CACHE_TOTALS_KEY, CacheEntry, CacheTotals, FillClaim, KeptKind, attachment_key,
        claim_key,
    };
    use aruna_core::structs::storage::distribution::source_root::{SourceRoot, root_key};

    let set_id = set_root().set_id();
    let cursor = BootstrapCursor {
        intent: [0x5c; 32],
        watermark: 1_790_011_000_000,
        after: Some(vec![0x64; 4]),
        pending: vec![vec![0x65; 4]],
        walked: true,
        done: false,
        versions: 3,
        bytes: 3_072,
    };
    let identity = [0x66; 32];
    let attachment = Attachment {
        blake3: BLAKE3,
        location: location(),
    };
    let entry = CacheEntry {
        key: identity,
        blake3: BLAKE3,
        location: location(),
        size: 1_024,
        order: ORDER,
    };
    let totals = CacheTotals {
        bytes: 1_024,
        entries: 1,
    };
    let claim = FillClaim {
        claim_id: CLAIM,
        claimed_at_ms: 1_790_011_100_000,
    };
    let root = SourceRoot {
        kind: SourceConnectorKind::S3,
        public_config: BTreeMap::from([(
            "endpoint".to_string(),
            "https://s3.example.org".to_string(),
        )]),
        namespace: Some("sample-namespace".to_string()),
    };
    let digest = root.digest().expect("root digest");
    let member = MemberReservation {
        bucket: BUCKET.to_string(),
        cache_bytes: 1 << 30,
    };
    let cached = entry.to_bytes().expect("cache entry encodes");
    let claimed = claim.to_bytes().expect("fill claim encodes");
    vec![
        sample(
            "bootstrap cursor",
            BOOTSTRAP_KEYSPACE,
            &bootstrap_key(set_id, MEMBER, RANGE),
            &cursor.to_bytes().expect("bootstrap cursor encodes"),
        ),
        sample(
            "kept attachment",
            ATTACHMENT_KEYSPACE,
            &attachment_key(set_id, VERSION),
            &attachment.to_bytes().expect("attachment encodes"),
        ),
        sample("cache entry", CACHE_ENTRY_KEYSPACE, &identity, &cached),
        sample(
            "cache order",
            CACHE_ORDER_KEYSPACE,
            &ORDER.to_bytes(),
            &cached,
        ),
        sample(
            "cache totals",
            CACHE_ENTRY_KEYSPACE,
            CACHE_TOTALS_KEY,
            &totals.to_bytes().expect("cache totals encode"),
        ),
        sample(
            "attachment fill claim",
            FILL_CLAIM_KEYSPACE,
            &claim_key(KeptKind::Attachment, set_id, VERSION, identity),
            &claimed,
        ),
        sample(
            "cache fill claim",
            FILL_CLAIM_KEYSPACE,
            &claim_key(KeptKind::Cache, set_id, VERSION, identity),
            &claimed,
        ),
        sample(
            "source root",
            SOURCE_ROOT_KEYSPACE,
            &root_key(set_id, &digest),
            &root.to_bytes().expect("source root encodes"),
        ),
        sample(
            "source root record",
            ROOT_RECORD_KEYSPACE,
            &digest,
            &root.to_bytes().expect("source root encodes"),
        ),
        sample(
            "member reservation",
            CAPACITY_RESERVATION_KEYSPACE,
            &set_id.to_bytes(),
            &member.to_bytes().expect("reservation encodes"),
        ),
        sample(
            "range reservation",
            CAPACITY_RESERVATION_KEYSPACE,
            &account_key(set_id, RANGE),
            &(1_u64 << 20).to_be_bytes(),
        ),
    ]
}

/// A full bucket whose next provider bucket could not be opened, and the counts of its open link.
fn overflow_rows() -> Vec<Sample> {
    use aruna_core::keyspaces::{BUCKET_OVERFLOW_KEYSPACE, IMPORT_COUNT_KEYSPACE};
    use aruna_core::structs::storage::overflow::{
        BucketLimits, BucketOverflow, OpenFailure, count_key, overflow_key,
    };
    use aruna_core::structs::storage::usage::BucketCounters;

    let overflow = BucketOverflow {
        limits: Some(BucketLimits {
            max_objects: Some(100_000),
            max_bytes: Some(5_000_000_000_000),
        }),
        open: IMPORT,
        failure: Some(OpenFailure {
            reason: "sample open failure".to_string(),
            at_ms: 1_790_012_000_000,
        }),
    };
    let counts = BucketCounters {
        objects: 100_000,
        logical_bytes: 3_072,
        ..Default::default()
    };
    vec![
        sample(
            "bucket overflow",
            BUCKET_OVERFLOW_KEYSPACE,
            &overflow_key(GROUP, BUCKET),
            &overflow.to_bytes().expect("overflow encodes"),
        ),
        sample(
            "import counts",
            IMPORT_COUNT_KEYSPACE,
            &count_key(IMPORT),
            &counts.to_bytes().expect("counters encode"),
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

fn location() -> BackendLocation {
    BackendLocation {
        backend: BackendRef::node_default(),
        storage_class: Some("STANDARD".to_string()),
        root: "/data/blobstore".to_string(),
        storage_bucket: "aruna".to_string(),
        backend_path: "objects/sample.bin".to_string(),
        ulid: LOCATION,
        format: StoredFormat::default(),
        created_by: USER,
        created_at: at(1_790_002_100),
        staging: false,
        partial: true,
        blob_size: 1_024,
        hashes: HashMap::from([
            (HASH_MD5.to_string(), vec![0xaa; 16]),
            (HASH_SHA256.to_string(), vec![0x5c; 32]),
        ]),
    }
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

/// A change of a group that waits for the events its author knew.
fn waiting_row() -> Sample {
    use aruna_core::admin_documents::{
        AdminDocumentClock, AdminDocumentEvent, AdminDocumentOperation, AdminDocumentTarget,
        KnownClocks,
    };
    use aruna_core::document::{DocumentEvent, DocumentTarget};
    use aruna_core::document_apply::waiting::{WaitingEvent, waiting_key};
    use aruna_core::keyspaces::ADMIN_WAITING_KEYSPACE;
    use aruna_core::structs::sync_quarantine::SyncQuarantineIdentity;
    let clock = |number| AdminDocumentClock::default().with_observed(node(), number);
    let event = AdminDocumentEvent {
        event_id: EVENT,
        target: AdminDocumentTarget::Group { group_id: GROUP },
        origin_node_id: node(),
        origin_seq: 3,
        observed: clock(2),
        known_clocks: Some(KnownClocks {
            nodes: clock(4),
            rights: clock(5),
            group: Some((GROUP, clock(6))),
        }),
        actor: actor(),
        op: AdminDocumentOperation::GroupAssignmentAdded {
            role_id: ROLE,
            user_id: ALIAS,
        },
    };
    let key = waiting_key(&event);
    let waiting = WaitingEvent {
        identity: SyncQuarantineIdentity {
            topic: irokle::TopicId::from_bytes([0x64; 32]),
            actor: irokle::ActorId::from_bytes([0x65; 32]),
            actor_seq: 7,
            position: 1,
        },
        event: DocumentEvent::AdminOperation {
            target: DocumentTarget::GroupAuthorization { group_id: GROUP },
            event: Box::new(event),
            placement: PlacementRef {
                strategy_id: STRATEGY,
                shard: 9,
            },
            origin_signature: iroh::Signature::from_bytes(&[0x66; 64]),
        },
        since_ms: 1_790_008_000_000,
    };
    sample(
        "waiting admin event",
        ADMIN_WAITING_KEYSPACE,
        &key,
        &waiting.to_bytes().expect("waiting event encodes"),
    )
}

/// The user acting through a portal session under one path restriction.
fn auth_context() -> AuthContext {
    use aruna_core::structs::identity::auth::SessionRef;

    AuthContext {
        user_id: USER,
        realm_id: REALM,
        path_restrictions: Some(vec![restriction()]),
        session: Some(SessionRef {
            sid: SESSION.to_string(),
            kind: SessionKind::Portal,
            name: Some("Sample Admin".to_string()),
            via: Some(ALIAS),
        }),
    }
}

/// A relationship from a prefix of the sample bucket to a bucket on the peer, which failed once.
fn relationship() -> SyncRelationship {
    use aruna_core::structs::storage::replication::ArunaArn;
    use aruna_core::structs::sync_relationship::{
        ReferenceHandling, SyncCounters, SyncMode, SyncState, SyncStatusSnapshot,
    };

    SyncRelationship {
        id: RELATIONSHIP,
        source: ArunaArn::s3_object_prefix(REALM, node(), BUCKET, "raw/").expect("source arn"),
        target: ArunaArn::s3_bucket(REALM, peer(), MIRROR).expect("target arn"),
        mode: SyncMode::Continuous,
        reference_handling: ReferenceHandling::Materialize,
        reference_serving: true,
        replicate_deletes: true,
        created_by: USER,
        created_at: at(1_790_006_000),
        state: SyncState::Failed {
            reason: "sample sync failure".to_string(),
        },
        status: SyncStatusSnapshot {
            last_synced_at: Some(at(1_790_006_050)),
            last_error: Some("sample sync error".to_string()),
            counters: SyncCounters {
                versions_synced: 1,
                bytes_synced: 2,
                failures: 3,
                consecutive_failures: 4,
            },
        },
    }
}

/// The root of the sample distributed bucket; this node publishes its revisions.
fn set_root() -> SetRoot {
    SetRoot {
        publisher: node(),
        owner_group: GROUP,
        nonce: [0x5b; 16],
    }
}

/// The lower key range of the sample distributed bucket, split from an earlier range.
fn key_range() -> KeyRange {
    KeyRange {
        range_id: RANGE,
        lower: String::new(),
        upper: Some("m".to_string()),
        lineage: Some(PARENT),
        coordinator: MEMBER,
        epoch: 4,
        replicas: vec![MEMBER],
    }
}

fn node() -> NodeId {
    iroh::SecretKey::from_bytes(&[0x22; 32]).public()
}

fn peer() -> NodeId {
    iroh::SecretKey::from_bytes(&[0x23; 32]).public()
}

fn at(seconds: u64) -> SystemTime {
    UNIX_EPOCH + Duration::from_secs(seconds)
}
