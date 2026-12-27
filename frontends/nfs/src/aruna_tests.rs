//! Tests of the Aruna NFS backend: errors, hosts, keys, revocation, folders, job view writes,
//! replay rechecks, closes through revoked bindings, read lock checks and hidden pages.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};

use aruna_core::cursor::position_text;
use aruna_core::keyspaces::S3_BUCKET_KEYSPACE;
use aruna_core::structs::execution::job::identity::JobId;
use aruna_core::structs::execution::job::local::workspace_credential_id;
use aruna_core::structs::storage::vfs::{
    EnrolledHostRecord, ExclusiveCreate, FileIdentity, StageScope,
};
use aruna_core::user::id::UserId;
use aruna_core::vfs_effects::{ByteRange, ReadLockCheck, VfsFailure};
use aruna_ops_data::vfs::handles::{ListNext, ListResume};
use aruna_ops_data::vfs::{EnrollHostOperation, RevokeHostOperation, RotateHostOperation};
use aruna_ops_data::vfs::{EnrollInput, HostChange};
use aruna_runner::driver::drive;
use aruna_runner::position::{open_position, seal_position};
use aruna_runner::testing::{memory_context, write_value};

use super::admit::host_allows;
use super::exports::{holds, resume_after, root_key};
use super::writes::{
    covers, lock_check, must_flush, owner_number, replay_reads, replayed_create, stage_owner,
};
use super::*;
use crate::backend::{ReadSource, ReplayAccess, ReplayCheck};
use crate::rpc::RpcPrincipal;
use crate::types::share;

/// The ed25519 base point, a valid node key.
const NODE_KEY: [u8; 32] = [
    0x58, 0x66, 0x66, 0x66, 0x66, 0x66, 0x66, 0x66, 0x66, 0x66, 0x66, 0x66, 0x66, 0x66, 0x66, 0x66,
    0x66, 0x66, 0x66, 0x66, 0x66, 0x66, 0x66, 0x66, 0x66, 0x66, 0x66, 0x66, 0x66, 0x66, 0x66, 0x66,
];

fn owner() -> UserId {
    UserId::new(Ulid::from_parts(1, 5), RealmId([1; 32]))
}

fn backend() -> ArunaNfsBackend {
    ArunaNfsBackend::new(ArunaNfsConfig {
        context: Arc::new(memory_context()),
        realm_id: RealmId([1; 32]),
        node_id: NodeId::from_bytes(&NODE_KEY).expect("the base point is a valid key"),
    })
}

fn binding(target: NfsMountTarget) -> NfsMountBinding {
    NfsMountBinding {
        mount_id: Ulid::from_parts(2, 1),
        host_id: Ulid::from_parts(3, 1),
        owner: owner(),
        access_key: "AKVIEW".to_string(),
        group_id: Ulid::from_parts(4, 1),
        target,
        read_only: false,
        allowed_networks: Vec::new(),
        display_uid: 1000,
        display_gid: 1000,
        mode: 0o755,
        created_at_ms: 1,
        revoked_at_ms: None,
    }
}

fn host_record(networks: &[&str], revoked: Option<u64>) -> EnrolledHostRecord {
    EnrolledHostRecord {
        host_id: Ulid::from_parts(3, 1),
        owner: owner(),
        fingerprints: vec![[7; 32]],
        allowed_networks: networks.iter().map(|network| network.to_string()).collect(),
        worker_pool: false,
        created_at_ms: 1,
        revoked_at_ms: revoked,
    }
}

/// Enrolls a host of `owner()` with the certificate key `key` and `networks`.
async fn enroll_host(backend: &ArunaNfsBackend, key: u8, networks: &[&str]) -> EnrolledHostRecord {
    let enroll = EnrollHostOperation::new(EnrollInput {
        owner: owner(),
        fingerprints: vec![[key; 32]],
        proven: [key; 32],
        allowed_networks: networks.iter().map(|network| network.to_string()).collect(),
        worker_pool: false,
    });
    drive(enroll, &backend.context)
        .await
        .expect("host enrolled")
}

fn client_owner(name: &'static [u8]) -> OwnerKey {
    OwnerKey {
        client_id: 1,
        owner: Bytes::from_static(name),
    }
}

fn bucket_binding() -> NfsMountBinding {
    binding(NfsMountTarget::for_bucket("data", 7).expect("a bucket"))
}

fn peer(last: u8) -> IpAddr {
    IpAddr::V4(Ipv4Addr::new(10, 1, 2, last))
}

fn principal() -> RpcPrincipal {
    RpcPrincipal::Sys {
        uid: 1000,
        gid: 1000,
    }
}

/// A caller of `binding` after the backend admitted it for this compound.
fn admitted(backend: &ArunaNfsBackend, binding: &NfsMountBinding) -> Caller {
    backend
        .tables
        .lock()
        .mounts
        .insert(binding.mount_id, binding.clone());
    let host = HostIdentity {
        host_id: binding.host_id,
        owner: binding.owner,
        fingerprint: None,
    };
    Caller {
        host,
        peer: peer(1),
        export: Arc::new(MountExport {
            mount_id: binding.mount_id,
            host_id: binding.host_id,
            principal: binding.owner,
            access_key: binding.access_key.clone(),
            incarnation: 9,
            root: aruna_ops_data::vfs::path::JOB_ROOT,
            read_only: true,
            persistent: true,
        }),
    }
}

#[test]
fn vfs_errors_map() {
    let cases = [
        (VfsError::NotFound, NfsStat4::NoEntry),
        (VfsError::Denied, NfsStat4::Access),
        (VfsError::InvalidName, NfsStat4::Invalid),
        (VfsError::NameTooLong, NfsStat4::NameTooLong),
        (VfsError::IsDirectory, NfsStat4::IsDirectory),
        (VfsError::NotDirectory, NfsStat4::NotDirectory),
        (VfsError::NotEmpty, NfsStat4::NotEmpty),
        (VfsError::Exists, NfsStat4::Exist),
        (VfsError::CrossExport, NfsStat4::Xdev),
        (VfsError::ReadOnly, NfsStat4::ReadOnly),
        (VfsError::Distributed, NfsStat4::Access),
        (VfsError::VaultLocked, NfsStat4::Access),
        (VfsError::KeyRequired, NfsStat4::Access),
        (VfsError::Quarantined, NfsStat4::Access),
        (VfsError::QuotaExceeded, NfsStat4::QuotaExceeded),
        (VfsError::NoSpace, NfsStat4::NoSpace),
        (VfsError::ShareViolation, NfsStat4::ShareDenied),
        (VfsError::LockConflict, NfsStat4::Denied),
        (VfsError::DeletePending, NfsStat4::Access),
        (VfsError::StaleHandle, NfsStat4::Stale),
        (VfsError::ExpiredHandle, NfsStat4::FilehandleExpired),
        (VfsError::BadCookie, NfsStat4::BadCookie),
        (VfsError::Conflict, NfsStat4::Delay),
        (VfsError::Unavailable("busy".into()), NfsStat4::Delay),
        (VfsError::CorruptStage, NfsStat4::Io),
        (VfsError::Storage("disk".into()), NfsStat4::Io),
        (VfsError::Vfs(VfsFailure::NoSpace), NfsStat4::Io),
    ];
    for (error, status) in cases {
        assert_eq!(vfs_status(&error), status, "{error:?}");
    }
}

#[test]
fn view_errors_map() {
    let cases = [
        (ViewError::NotFound, NfsStat4::NoEntry),
        (ViewError::Denied, NfsStat4::Access),
        (ViewError::MissingVersion, NfsStat4::Stale),
        (ViewError::Locked, NfsStat4::Access),
        (ViewError::KeyRequired, NfsStat4::Access),
        (ViewError::Unavailable("down".into()), NfsStat4::Io),
        (ViewError::AmbiguousTree, NfsStat4::Io),
    ];
    for (error, status) in cases {
        assert_eq!(view_status(&error), status, "{error:?}");
    }
}

#[test]
fn networks_admit_peers() {
    let networks = vec!["10.1.0.0/16".to_string(), "fd00::/8".to_string()];
    assert!(network_allows(&networks, peer(3)));
    assert!(!network_allows(
        &networks,
        IpAddr::V4(Ipv4Addr::new(10, 2, 0, 1))
    ));
    let local = IpAddr::V6(Ipv6Addr::new(0xfd00, 0, 0, 0, 0, 0, 0, 1));
    assert!(network_allows(&networks, local));
    // An IPv4 peer seen on a dual-stack socket is still checked as IPv4.
    let mapped = IpAddr::V6(Ipv4Addr::new(10, 1, 9, 9).to_ipv6_mapped());
    assert!(network_allows(&networks, mapped));
    assert!(!network_allows(&["not a network".to_string()], peer(3)));
    assert!(!network_allows(&[], peer(3)));
}

#[test]
fn revoked_hosts_refused() {
    assert!(host_allows(&host_record(&["10.1.0.0/16"], None), peer(1)));
    assert!(!host_allows(
        &host_record(&["10.1.0.0/16"], Some(5)),
        peer(1)
    ));
    assert!(!host_allows(
        &host_record(&["192.168.0.0/16"], None),
        peer(1)
    ));
}

#[test]
fn folders_hold_components() {
    let target = NfsMountTarget::for_folder("data", 7, "team").expect("a canonical folder");
    let folder = binding(target);
    assert_eq!(root_key(&folder), "team");
    assert!(holds(&folder, "team"));
    assert!(holds(&folder, "team/a"));
    assert!(holds(&folder, "team/a/b"));
    assert!(!holds(&folder, "team-old/a"));
    assert!(!holds(&folder, "teamwork"));
    assert!(!holds(&folder, "other/team/a"));
    let whole = binding(NfsMountTarget::for_bucket("data", 7).expect("a bucket"));
    assert_eq!(root_key(&whole), "");
    assert!(holds(&whole, "team-old/a"));
}

#[tokio::test]
async fn views_refuse_writes() {
    let backend = backend();
    let view = binding(NfsMountTarget::JobInputView {
        job_id: JobId::from_bytes([8; 16]),
    });
    let caller = admitted(&backend, &view);
    let object = ObjectRef {
        mount_id: view.mount_id,
        object_id: aruna_ops_data::vfs::path::JOB_ROOT,
    };
    let state = IoState::Anonymous;
    let write = backend
        .write(
            &caller,
            object,
            &state,
            0,
            Bytes::from_static(b"x"),
            StableHow::FileSync,
        )
        .await;
    assert_eq!(write, Err(NfsStat4::ReadOnly));
    let resize = AttributeChange {
        size: Some(0),
        ..AttributeChange::default()
    };
    let setattr = backend
        .set_attributes(&caller, object, &state, &resize)
        .await;
    assert_eq!(setattr, Err(NfsStat4::ReadOnly));
    assert_eq!(
        backend.commit(&caller, object, 0, 0).await,
        Err(NfsStat4::ReadOnly)
    );
    let change = AttributeChange::default();
    let writer = ShareRequest {
        owner: OwnerKey {
            client_id: 1,
            owner: Bytes::from_static(b"owner"),
        },
        access: share::WRITE,
        deny: 0,
    };
    let create = backend
        .create_file(
            &caller,
            object,
            "new",
            CreateMode::Guarded,
            &writer,
            &change,
        )
        .await;
    assert_eq!(create, Err(NfsStat4::ReadOnly));
    let mkdir = backend
        .create_directory(&caller, object, "dir", &change)
        .await;
    assert_eq!(mkdir, Err(NfsStat4::ReadOnly));
    assert_eq!(
        backend.remove(&caller, object, "a").await,
        Err(NfsStat4::ReadOnly)
    );
    let rename = backend.rename(&caller, object, "a", object, "b").await;
    assert_eq!(rename, Err(NfsStat4::ReadOnly));
    assert_eq!(
        backend.open(&caller, object, &writer).await,
        Err(NfsStat4::ReadOnly)
    );
}

// The handle row alone decides: the create it keeps must be the same binding
// and verifier, so a file deleted and created again refuses the retried create.
#[test]
fn row_decides_replay() {
    let original = ObjectRef {
        mount_id: Ulid(1),
        object_id: 5,
    };
    let created = ExclusiveCreate {
        mount_id: Ulid(1),
        verifier: [4; 8],
    };
    assert_eq!(
        replayed_create(created, Ok((original, Some(created)))),
        Ok(original)
    );
    let replacement = ObjectRef {
        object_id: 6,
        ..original
    };
    let other = ExclusiveCreate {
        verifier: [5; 8],
        ..created
    };
    let elsewhere = ExclusiveCreate {
        mount_id: Ulid(2),
        ..created
    };
    for kept in [None, Some(other), Some(elsewhere)] {
        let answer = replayed_create(created, Ok((replacement, kept)));
        assert_eq!(answer, Err(NfsStat4::Exist), "{kept:?}");
    }
    let directory = replayed_create(created, Err(VfsError::IsDirectory));
    assert_eq!(directory, Err(NfsStat4::Exist));
    let gone = replayed_create(created, Err(VfsError::NotFound));
    assert_eq!(gone, Err(NfsStat4::NoEntry));
    let denied = replayed_create(created, Err(VfsError::Denied));
    assert_eq!(denied, Err(NfsStat4::Access));
}

#[tokio::test]
async fn fingerprint_finds_host() {
    let backend = backend();
    let enroll = EnrollHostOperation::new(EnrollInput {
        owner: owner(),
        fingerprints: vec![[7; 32]],
        proven: [7; 32],
        allowed_networks: vec!["10.1.0.0/16".to_string()],
        worker_pool: false,
    });
    let host = drive(enroll, &backend.context)
        .await
        .expect("host enrolled");
    let found = backend.enrolled_host([7; 32], peer(4)).await;
    assert_eq!(found.map(|found| found.host_id), Some(host.host_id));
    let outside = IpAddr::V4(Ipv4Addr::new(192, 168, 1, 1));
    assert_eq!(backend.enrolled_host([7; 32], outside).await, None);
    assert_eq!(backend.enrolled_host([9; 32], peer(4)).await, None);
}

#[tokio::test]
async fn lapsed_replay_refused() {
    let backend = backend();
    let enroll = EnrollHostOperation::new(EnrollInput {
        owner: owner(),
        fingerprints: vec![[7; 32]],
        proven: [7; 32],
        allowed_networks: vec!["10.1.0.0/16".to_string()],
        worker_pool: false,
    });
    let host = drive(enroll, &backend.context)
        .await
        .expect("host enrolled");
    let identity = HostIdentity {
        host_id: host.host_id,
        owner: host.owner,
        fingerprint: Some([7; 32]),
    };
    let grant = |peer, mounts| ReplayGrant {
        host: identity,
        peer,
        principal: principal(),
        mounts,
        checks: Vec::new(),
    };
    assert_eq!(
        backend.recheck_replay(&grant(peer(4), Vec::new())).await,
        Ok(())
    );
    let outside = IpAddr::V4(Ipv4Addr::new(192, 168, 1, 1));
    let moved = backend.recheck_replay(&grant(outside, Vec::new())).await;
    assert_eq!(moved, Err(NfsStat4::Access));
    // A deleted binding, or one whose key is gone, never releases its cached reply.
    let deleted = backend
        .recheck_replay(&grant(peer(4), vec![Ulid::from_parts(5, 5)]))
        .await;
    assert_eq!(deleted, Err(NfsStat4::Access));
    let unknown = HostIdentity {
        host_id: Ulid::from_parts(6, 6),
        owner: owner(),
        fingerprint: None,
    };
    let mut lost = grant(peer(4), Vec::new());
    lost.host = unknown;
    assert_eq!(backend.recheck_replay(&lost).await, Err(NfsStat4::Access));
}

#[tokio::test]
async fn loopback_admits_one() {
    let backend = backend();
    let host = enroll_host(&backend, 7, &["127.0.0.1/32", "::1/128", "10.1.0.0/16"]).await;
    let ipv4 = backend.loopback_host(IpAddr::V4(Ipv4Addr::LOCALHOST)).await;
    assert_eq!(ipv4.map(|found| found.host_id), Some(host.host_id));
    let ipv6 = backend.loopback_host(IpAddr::V6(Ipv6Addr::LOCALHOST)).await;
    assert_eq!(ipv6.map(|found| found.host_id), Some(host.host_id));
    // A peer in the host's networks is still no loopback connection.
    assert_eq!(backend.loopback_host(peer(4)).await, None);
}

#[tokio::test]
async fn loopback_refuses_ambiguity() {
    let backend = backend();
    let local = IpAddr::V4(Ipv4Addr::LOCALHOST);
    assert_eq!(backend.loopback_host(local).await, None);
    enroll_host(&backend, 7, &["127.0.0.1/32"]).await;
    enroll_host(&backend, 8, &["127.0.0.0/8"]).await;
    assert_eq!(backend.loopback_host(local).await, None);
}

#[tokio::test]
async fn revoked_loopback_refused() {
    let backend = backend();
    let host = enroll_host(&backend, 7, &["127.0.0.1/32"]).await;
    let revoke = RevokeHostOperation::new(host.host_id, owner(), HostChange::Revoke);
    drive(revoke, &backend.context).await.expect("host revoked");
    let local = IpAddr::V4(Ipv4Addr::LOCALHOST);
    assert_eq!(backend.loopback_host(local).await, None);
}

// A rotated key ends what its connection may do at once, even with no revocation event: replays
// and mount admission check the proven key against the host record.
#[tokio::test]
async fn rotated_key_refused() {
    let backend = backend();
    let host = enroll_host(&backend, 7, &["10.1.0.0/16"]).await;
    let found = backend.enrolled_host([7; 32], peer(4)).await;
    let found = found.expect("the enrolled key admits");
    assert_eq!(found.fingerprint, Some([7; 32]));
    let grant = ReplayGrant {
        host: found,
        peer: peer(4),
        principal: principal(),
        mounts: Vec::new(),
        checks: Vec::new(),
    };
    assert_eq!(backend.recheck_replay(&grant).await, Ok(()));
    let rotate = HostChange::Rotate {
        fingerprints: vec![[8; 32]],
        proven: [8; 32],
    };
    let rotate = RotateHostOperation::new(host.host_id, owner(), rotate);
    drive(rotate, &backend.context).await.expect("key rotated");
    assert_eq!(backend.recheck_replay(&grant).await, Err(NfsStat4::Access));
    let mount = backend
        .mount_export(&found, peer(4), Ulid::from_parts(5, 5))
        .await;
    assert_eq!(mount, Err(NfsStat4::Access));
}

// A replay is admitted again for each object use: a gone run, a missing bucket, a write on a
// view or a use outside the grant's bindings refuses it.
#[tokio::test]
async fn replay_checks_objects() {
    let backend = backend();
    let host = enroll_host(&backend, 7, &["10.1.0.0/16"]).await;
    let view = binding(NfsMountTarget::JobInputView {
        job_id: JobId::from_bytes([8; 16]),
    });
    let root = ObjectRef {
        mount_id: view.mount_id,
        object_id: aruna_ops_data::vfs::path::JOB_ROOT,
    };
    let check = |access| ReplayCheck {
        object: root,
        access,
    };
    let head = backend
        .recheck_view(&view, &check(ReplayAccess::Head))
        .await;
    assert!(head.is_err(), "a view of a gone run shows nothing");
    let write = backend
        .recheck_view(&view, &check(ReplayAccess::Write))
        .await;
    assert_eq!(write, Err(NfsStat4::ReadOnly));
    let bucket = binding(NfsMountTarget::for_bucket("data", 7).expect("a bucket"));
    let live = ReplayCheck {
        object: ObjectRef {
            mount_id: bucket.mount_id,
            object_id: LIVE_ROOT,
        },
        access: ReplayAccess::List,
    };
    let listed = backend.recheck_live(&bucket, &live).await;
    assert!(listed.is_err(), "a missing bucket lists nothing");
    let grant = ReplayGrant {
        host: HostIdentity {
            host_id: host.host_id,
            owner: host.owner,
            fingerprint: Some([7; 32]),
        },
        peer: peer(4),
        principal: principal(),
        mounts: Vec::new(),
        checks: vec![check(ReplayAccess::Head)],
    };
    assert_eq!(backend.recheck_replay(&grant).await, Err(NfsStat4::Access));
}

// A deleted binding stops serving at once, but the engine's cleanup still releases the opens
// and locks made through it; the binding is forgotten once nothing holds it.
#[tokio::test]
async fn revoked_mount_releases() {
    let backend = backend();
    let view = binding(NfsMountTarget::JobInputView {
        job_id: JobId::from_bytes([8; 16]),
    });
    let caller = admitted(&backend, &view);
    let object = ObjectRef {
        mount_id: view.mount_id,
        object_id: aruna_ops_data::vfs::path::JOB_ROOT,
    };
    let owner = OwnerKey {
        client_id: 1,
        owner: Bytes::from_static(b"owner"),
    };
    let locked = backend
        .lock(&caller, object, &owner, LockKind::Read, LockRange::ALL)
        .await;
    assert_eq!(locked, Ok(()));
    backend.publish_revocation(Revocation::Mount(view.mount_id));
    let shown = backend.attributes(&caller, object).await;
    assert_eq!(shown, Err(NfsStat4::Stale));
    assert_eq!(backend.close(&caller, object, &owner).await, Ok(()));
    assert!(
        backend.tables.lock().closing.contains_key(&view.mount_id),
        "a lock still holds the binding"
    );
    let range = LockRange::ALL;
    let unlocked = backend.unlock(&caller, object, &owner, range).await;
    assert_eq!(unlocked, Ok(false));
    assert!(backend.tables.lock().closing.is_empty());
    let again = backend.unlock(&caller, object, &owner, range).await;
    assert_eq!(again, Err(NfsStat4::Stale));
}

// A lock released in pieces is gone with its last piece, also one up to the end of the file.
#[test]
fn unlock_cuts_ranges() {
    let backend = backend();
    let object = ObjectRef {
        mount_id: Ulid::from_parts(2, 1),
        object_id: 5,
    };
    let owner = client_owner(b"owner");
    let range = |offset, length| LockRange { offset, length };
    for (held, rest) in [
        (range(0, 100), range(50, 50)),
        (LockRange::ALL, range(50, u64::MAX)),
    ] {
        backend.remember_lock(object, &owner, held);
        assert!(backend.forget_lock(object, &owner, range(10, 40)));
        assert!(backend.forget_lock(object, &owner, rest));
        assert!(!backend.forget_lock(object, &owner, range(0, 10)));
    }
}

// A worker pool host mounts the per-attempt binding of another owner; any other host only its
// owner's, and no host the binding of another host.
#[test]
fn worker_pool_mounts() {
    let mut tenant = bucket_binding();
    tenant.owner = UserId::new(Ulid::from_parts(9, 9), RealmId([1; 32]));
    let plain = host_record(&["10.1.0.0/16"], None);
    let mut pool = plain.clone();
    pool.worker_pool = true;
    assert!(pool.admits(&tenant));
    assert!(!plain.admits(&tenant));
    assert!(plain.admits(&bucket_binding()));
    let mut elsewhere = tenant.clone();
    elsewhere.host_id = Ulid::from_parts(3, 2);
    assert!(!pool.admits(&elsewhere));
}

// A replayed READ is admitted again only on the exact bytes it served: a missing source or one
// naming neither version nor instance refuses, and a withdrawn version never falls back to the
// current head.
#[tokio::test]
async fn replay_needs_source() {
    let backend = backend();
    let bucket = bucket_binding();
    let object = ObjectRef {
        mount_id: bucket.mount_id,
        object_id: 5,
    };
    let read = |source| ReplayCheck {
        object,
        access: ReplayAccess::Read {
            offset: 0,
            length: 4,
            source,
        },
    };
    let missing = backend.recheck_live(&bucket, &read(None)).await;
    assert_eq!(missing, Err(NfsStat4::Access));
    let unpinned = ReadSource {
        key: "a".to_string(),
        version_id: None,
        instance_id: None,
        base_ranges: Vec::new(),
        returned: 0,
    };
    let unpinned = backend.recheck_live(&bucket, &read(Some(unpinned))).await;
    assert_eq!(unpinned, Err(NfsStat4::Access));
    let outside = ReadSource {
        key: "a".to_string(),
        version_id: Some(Ulid::from_parts(7, 7)),
        instance_id: None,
        base_ranges: Vec::new(),
        returned: 0,
    };
    let folder = binding(NfsMountTarget::for_folder("data", 7, "team").expect("a folder"));
    let confined = backend
        .recheck_live(&folder, &read(Some(outside.clone())))
        .await;
    assert_eq!(confined, Err(NfsStat4::Access));
    let withdrawn = backend.recheck_live(&bucket, &read(Some(outside))).await;
    assert!(
        withdrawn.is_err(),
        "a version the node cannot serve refuses"
    );
}

// A CLOSE retried after its open ended with an error answers that error again; the engine's
// release forgets it, and so does deleting the binding.
#[tokio::test]
async fn retried_close_repeats() {
    let backend = backend();
    let bucket = bucket_binding();
    let caller = admitted(&backend, &bucket);
    let object = ObjectRef {
        mount_id: bucket.mount_id,
        object_id: 5,
    };
    let owner = client_owner(b"owner");
    let key = (object, owner.clone());
    let refused = NfsStat4::QuotaExceeded;
    backend
        .tables
        .lock()
        .closed_errors
        .insert(key.clone(), refused);
    for _ in 0..2 {
        assert_eq!(backend.close(&caller, object, &owner).await, Err(refused));
    }
    assert_eq!(backend.release_open(&caller, object, &owner).await, Ok(()));
    assert_eq!(backend.close(&caller, object, &owner).await, Ok(()));
    backend
        .tables
        .lock()
        .closed_errors
        .insert(key, NfsStat4::Io);
    backend.publish_revocation(Revocation::Mount(bucket.mount_id));
    assert!(backend.tables.lock().closed_errors.is_empty());
}

// A client that came back opens its file again while the server still saves the lost open. The
// end of the old open leaves the new one, or its unsaved writes would be dropped unnoticed.
#[test]
fn reopened_file_stays() {
    let object = ObjectRef {
        mount_id: Ulid::from_parts(2, 1),
        object_id: 5,
    };
    let key = (object, client_owner(b"owner"));
    let (lost, reopened) = (Ulid::from_parts(8, 1), Ulid::from_parts(8, 2));
    let slot = OpenSlot {
        open_id: reopened,
        instance_id: 3,
        key: "a".to_string(),
        write: true,
        identity: HandleIdentity::File(FileIdentity::Committed {
            life_id: Ulid::from_parts(8, 3),
        }),
        version_id: None,
        size: 4,
        access: share::BOTH,
        deny: 0,
    };
    let mut tables = Tables::default();
    tables.opens.insert(key.clone(), slot);
    assert!(!tables.end_open(&key, lost));
    assert!(tables.opens.contains_key(&key), "the new open was dropped");
    assert!(tables.end_open(&key, reopened));
    assert!(tables.opens.is_empty());
}

// A close through a deleted binding, or one whose host is gone, never publishes through it;
// a release that could not end the open keeps it, so the engine retries it.
#[tokio::test]
async fn revoked_close_withholds() {
    let backend = backend();
    let bucket = bucket_binding();
    let caller = admitted(&backend, &bucket);
    let unknown = backend.release_admitted(&caller, &bucket).await;
    assert_eq!(
        unknown,
        Ok(false),
        "a host without a record never publishes"
    );
    backend.publish_revocation(Revocation::Mount(bucket.mount_id));
    let deleted = backend.release_admitted(&caller, &bucket).await;
    assert_eq!(deleted, Ok(false));
    let object = ObjectRef {
        mount_id: bucket.mount_id,
        object_id: 5,
    };
    let owner = client_owner(b"owner");
    let slot = OpenSlot {
        open_id: Ulid::from_parts(8, 1),
        instance_id: 3,
        key: "a".to_string(),
        write: true,
        identity: HandleIdentity::File(FileIdentity::Committed {
            life_id: Ulid::from_parts(8, 2),
        }),
        version_id: Some(Ulid::from_parts(8, 3)),
        size: 4,
        access: share::BOTH,
        deny: 0,
    };
    let key = (object, owner.clone());
    backend.tables.lock().opens.insert(key.clone(), slot);
    let released = backend.release_open(&caller, object, &owner).await;
    assert_eq!(
        released,
        Err(NfsStat4::Delay),
        "a node without file server state keeps the open"
    );
    let tables = backend.tables.lock();
    assert!(tables.opens.contains_key(&key));
    assert!(tables.closing.contains_key(&bucket.mount_id));
}

// A bucket row that cannot be read answers DELAY on close instead of a close without a parent
// marker; only a missing row closes without one. A revoked close keeps its open as well.
#[tokio::test]
async fn marker_errors_delay() {
    let backend = backend();
    let bucket = bucket_binding();
    assert_eq!(backend.marker_template(&bucket).await, Ok(None));
    let storage = &backend.context.storage_handle;
    write_value(
        storage,
        S3_BUCKET_KEYSPACE,
        b"data".to_vec(),
        vec![0xff, 0x00, 0x01],
    )
    .await;
    assert_eq!(
        backend.marker_template(&bucket).await,
        Err(NfsStat4::Delay),
        "a corrupt bucket row is a transient failure, not a missing bucket"
    );
    let caller = admitted(&backend, &bucket);
    backend.publish_revocation(Revocation::Mount(bucket.mount_id));
    let object = ObjectRef {
        mount_id: bucket.mount_id,
        object_id: 5,
    };
    let owner = client_owner(b"owner");
    let slot = OpenSlot {
        open_id: Ulid::from_parts(8, 1),
        instance_id: 3,
        key: "a/b".to_string(),
        write: true,
        identity: HandleIdentity::File(FileIdentity::Committed {
            life_id: Ulid::from_parts(8, 2),
        }),
        version_id: Some(Ulid::from_parts(8, 3)),
        size: 4,
        access: share::BOTH,
        deny: 0,
    };
    let key = (object, owner.clone());
    backend.tables.lock().opens.insert(key.clone(), slot);
    let closed = backend.close(&caller, object, &owner).await;
    assert_eq!(closed, Err(NfsStat4::Delay));
    assert!(backend.tables.lock().opens.contains_key(&key));
}

// A cleanup release whose close failed as stale while the backend still holds the open answers
// DELAY, so the engine keeps it pending and retries it instead of dropping it.
#[tokio::test]
async fn stale_release_retried() {
    let backend = backend();
    let bucket = bucket_binding();
    let caller = admitted(&backend, &bucket);
    backend.tables.lock().mounts.remove(&bucket.mount_id);
    let object = ObjectRef {
        mount_id: bucket.mount_id,
        object_id: 5,
    };
    let owner = client_owner(b"owner");
    let slot = OpenSlot {
        open_id: Ulid::from_parts(8, 1),
        instance_id: 3,
        key: "a".to_string(),
        write: false,
        identity: HandleIdentity::File(FileIdentity::Committed {
            life_id: Ulid::from_parts(8, 2),
        }),
        version_id: Some(Ulid::from_parts(8, 3)),
        size: 4,
        access: share::READ,
        deny: 0,
    };
    let key = (object, owner.clone());
    backend.tables.lock().opens.insert(key.clone(), slot);
    let closed = backend.close(&caller, object, &owner).await;
    assert_eq!(closed, Err(NfsStat4::Stale));
    let released = backend.release_open(&caller, object, &owner).await;
    assert_eq!(released, Err(NfsStat4::Delay));
    assert!(backend.tables.lock().opens.contains_key(&key));
}

// A replayed READ that served committed bytes reads them again from that version alone: base
// ranges without a version refuse, and a version the node cannot serve refuses even while the
// open instance that overlays them still exists.
#[tokio::test]
async fn replay_rereads_base() {
    let backend = backend();
    let bucket = bucket_binding();
    let object = ObjectRef {
        mount_id: bucket.mount_id,
        object_id: 5,
    };
    let read = |source| ReplayCheck {
        object,
        access: ReplayAccess::Read {
            offset: 0,
            length: 4,
            source: Some(source),
        },
    };
    let base_ranges = vec![ByteRange {
        offset: 0,
        length: 4,
    }];
    let unversioned = ReadSource {
        key: "a".to_string(),
        version_id: None,
        instance_id: Some(3),
        base_ranges: base_ranges.clone(),
        returned: 4,
    };
    let unversioned = backend.recheck_live(&bucket, &read(unversioned)).await;
    assert_eq!(unversioned, Err(NfsStat4::Access));
    let overlaid = ReadSource {
        key: "a".to_string(),
        version_id: Some(Ulid::from_parts(7, 7)),
        instance_id: Some(3),
        base_ranges,
        returned: 4,
    };
    let overlaid = backend.recheck_live(&bucket, &read(overlaid)).await;
    assert!(overlaid.is_err(), "a missing base version refuses");
}

// A short committed read at the end of the file, and an empty one past it, replay on their
// version alone, so a CLOSE in the same compound that ended the instance never fails them; a
// version the node cannot serve, or a key outside the binding, still refuses.
#[tokio::test]
async fn short_eof_replays() {
    let version_id = Ulid::from_parts(7, 7);
    let short = ReadSource {
        key: "a".to_string(),
        version_id: Some(version_id),
        instance_id: Some(3),
        base_ranges: vec![ByteRange {
            offset: 0,
            length: 5,
        }],
        returned: 5,
    };
    let base = (None, Some(version_id));
    let reads = replay_reads(&short, (0, 4096));
    assert_eq!(reads, Ok(vec![(base, (0, 5)), (base, (0, 4096))]));
    let empty = ReadSource {
        base_ranges: Vec::new(),
        returned: 0,
        ..short.clone()
    };
    assert_eq!(replay_reads(&empty, (5, 4096)), Ok(vec![(base, (5, 4096))]));
    // Bytes the overlay served past the committed ones still need the instance.
    let mixed = ReadSource {
        returned: 8,
        ..short.clone()
    };
    let served = (Some(3), Some(version_id));
    let reads = replay_reads(&mixed, (0, 8));
    assert_eq!(reads, Ok(vec![(base, (0, 5)), (served, (0, 8))]));
    let backend = backend();
    let object = ObjectRef {
        mount_id: bucket_binding().mount_id,
        object_id: 5,
    };
    let read = ReplayCheck {
        object,
        access: ReplayAccess::Read {
            offset: 0,
            length: 4096,
            source: Some(short),
        },
    };
    let withdrawn = backend.recheck_live(&bucket_binding(), &read).await;
    assert!(
        withdrawn.is_err(),
        "a version the node cannot serve refuses"
    );
    let folder = binding(NfsMountTarget::for_folder("data", 7, "team").expect("a folder"));
    let confined = backend.recheck_live(&folder, &read).await;
    assert_eq!(confined, Err(NfsStat4::Access));
}

// Base ranges skip the overlay read only when together they cover the whole read.
#[test]
fn ranges_cover_reads() {
    let range = |offset, length| ByteRange { offset, length };
    assert!(covers(&[range(0, 4)], (0, 4)));
    assert!(covers(&[range(2, 2), range(0, 2)], (0, 4)));
    assert!(covers(&[], (3, 0)));
    assert!(!covers(&[range(0, 2)], (0, 4)));
    assert!(!covers(&[range(0, 1), range(2, 2)], (0, 4)));
    assert!(!covers(&[], (0, 1)));
}

// A job's attempt credential checkpoints an attempt stage, any other credential a user stage.
#[test]
fn job_stages_attempt() {
    let mut bucket = bucket_binding();
    assert_eq!(stage_owner(&bucket).scope, StageScope::User);
    let job_id = JobId::from_bytes([8; 16]);
    bucket.access_key = workspace_credential_id(job_id);
    let owner = stage_owner(&bucket);
    assert_eq!(owner.scope, StageScope::Attempt { job_id });
    assert_eq!(owner.access_key, bucket.access_key);
}

// The bypass stateid reads past byte locks, the anonymous one meets every exclusive lock, and
// an open reads as its lock owner when the stateid names one.
#[test]
fn read_lock_checks() {
    assert_eq!(lock_check(&IoState::Anonymous), ReadLockCheck::Anonymous);
    assert_eq!(lock_check(&IoState::Bypass), ReadLockCheck::Bypass);
    let owner = client_owner(b"owner");
    let locker = client_owner(b"lock");
    let open = IoState::Open {
        owner: owner.clone(),
        lock_owner: None,
    };
    assert_eq!(
        lock_check(&open),
        ReadLockCheck::Owner(owner_number(&owner))
    );
    let locked = IoState::Open {
        owner,
        lock_owner: Some(locker.clone()),
    };
    let expected = ReadLockCheck::Owner(owner_number(&locker));
    assert_eq!(lock_check(&locked), expected);
}

// A READDIR page whose entries were all hidden continues after its last position instead of
// answering an empty page, and a scan that would not move forward fails instead of looping.
#[test]
fn hidden_pages_skipped() {
    assert_eq!(resume_after(ListNext::End, &ListResume::Start), Ok(None));
    let text = position_text(&seal_position(b"hidden/key").expect("sealed"));
    let sealed = resume_after(ListNext::Sealed(text), &ListResume::Start);
    let Ok(Some(ListResume::Sealed(sealed))) = sealed else {
        panic!("unexpected position {sealed:?}");
    };
    let opened = open_position(&sealed);
    assert_eq!(opened.as_deref(), Some(&b"hidden/key"[..]), "it opens");
    let foreign = resume_after(ListNext::Sealed("s".to_string()), &ListResume::Start);
    assert_eq!(foreign, Err(NfsStat4::BadCookie));
    let first = resume_after(ListNext::After("a".to_string()), &ListResume::Start);
    assert_eq!(first, Ok(Some(ListResume::After("a".to_string()))));
    let before = ListResume::After("b".to_string());
    let next = resume_after(ListNext::After("c".to_string()), &before);
    assert_eq!(next, Ok(Some(ListResume::After("c".to_string()))));
    let stuck = resume_after(ListNext::After("b".to_string()), &before);
    assert_eq!(stuck, Err(NfsStat4::ServerFault));
}

#[tokio::test]
async fn scoped_bucket_mounts() {
    use std::time::SystemTime;

    use aruna_core::credential_encryption::{CredentialEncryptionKey, EncryptedS3Secret};
    use aruna_core::document::DocumentTarget;
    use aruna_core::keyspaces::{AUTH_KEYSPACE, GROUP_KEYSPACE, USER_ACCESS_KEYSPACE};
    use aruna_core::structs::identity::auth::{Actor, PathRestriction, Permission};
    use aruna_core::structs::identity::group::{Group, GroupAuthorizationDocument};
    use aruna_core::structs::identity::realm::{
        RealmAuthorizationDocument, RealmConfigDocument, RealmNodeKind,
    };
    use aruna_core::structs::storage::blob::{
        BucketInfo, UserAccess, bucket_permission_path, never_expiry,
    };
    use aruna_core::vfs_effects::VfsProtocol;
    use aruna_ops_data::vfs::{CreateMountOperation, MountInput, VfsAccessContext};

    let backend = backend();
    let storage = &backend.context.storage_handle;
    let group_id = Ulid::from_parts(4, 1);
    let actor = Actor {
        node_id: backend.node_id,
        user_id: owner(),
        realm_id: backend.realm_id,
    };
    let mut config = RealmConfigDocument::new(backend.realm_id, Vec::new(), 1);
    config.ensure_node(backend.node_id, RealmNodeKind::Management);
    let target = DocumentTarget::RealmConfig {
        realm_id: backend.realm_id,
    };
    write_value(
        storage,
        target.storage_keyspace(),
        target.storage_key().to_vec(),
        config.to_bytes(&actor).expect("config encodes"),
    )
    .await;
    let realm_auth = RealmAuthorizationDocument::default_realm_doc(backend.realm_id);
    write_value(
        storage,
        AUTH_KEYSPACE,
        backend.realm_id.as_bytes().to_vec(),
        realm_auth.to_bytes(&actor).expect("realm auth encodes"),
    )
    .await;
    let group = Group {
        display_name: "team".to_string(),
        group_id,
        realm_id: backend.realm_id,
        roles: Default::default(),
        owner: owner(),
    };
    write_value(
        storage,
        GROUP_KEYSPACE,
        group_id.to_bytes().to_vec(),
        group.to_bytes(&actor).expect("group encodes"),
    )
    .await;
    let group_auth =
        GroupAuthorizationDocument::default_group_doc(owner(), backend.realm_id, group_id);
    write_value(
        storage,
        AUTH_KEYSPACE,
        group_id.to_bytes().to_vec(),
        group_auth.to_bytes(&actor).expect("group auth encodes"),
    )
    .await;
    let bucket = BucketInfo {
        group_id,
        created_at: SystemTime::UNIX_EPOCH,
        created_by: owner(),
        cors_configuration: None,
        storage_routing: Vec::new(),
        placement_policies: Vec::new(),
        placement_policy_generation: 0,
        compression: Default::default(),
        distribution: None,
    };
    write_value(
        storage,
        S3_BUCKET_KEYSPACE,
        b"shared".to_vec(),
        bucket.to_bytes().expect("bucket encodes"),
    )
    .await;
    let root = bucket_permission_path(backend.realm_id, group_id, backend.node_id, "shared");
    let access_key = Ulid::from_parts(9, 1).to_string();
    let mut access = UserAccess {
        access_key: access_key.clone(),
        user_identity: owner(),
        group_id,
        secret: EncryptedS3Secret::empty(),
        expiry: never_expiry(),
        path_restrictions: Some(vec![PathRestriction {
            pattern: format!("{root}/**"),
            permission: Permission::READ,
        }]),
        issued_by: *backend.node_id.as_bytes(),
        revoked_at: None,
        session: None,
    };
    let seal_key = CredentialEncryptionKey::random();
    access
        .encrypt_secret(&seal_key, "secret", [3u8; 24])
        .expect("secret seals");
    write_value(
        storage,
        USER_ACCESS_KEYSPACE,
        access_key.as_bytes().to_vec(),
        access.to_bytes().expect("access encodes"),
    )
    .await;
    let host = enroll_host(&backend, 7, &["10.1.0.0/16"]).await;
    let scope = NfsMountTarget::for_bucket("shared", 0).expect("bucket target");
    let mount = CreateMountOperation::new(MountInput {
        context: VfsAccessContext {
            realm_id: backend.realm_id,
            node_id: backend.node_id,
            access_key,
            protocol: VfsProtocol::Nfs,
            target: scope,
            read_only: true,
            now_ms: aruna_clock::unix_timestamp_millis(),
        },
        caller: owner(),
        host_id: host.host_id,
        group_id,
        bucket: "shared".to_string(),
        prefix: None,
        job_id: None,
        read_only: true,
        allowed_networks: Vec::new(),
        display_uid: 1000,
        display_gid: 1000,
        mode: 0o755,
    });
    let created = drive(mount, &backend.context)
        .await
        .expect("mount creation admits a bucket/** credential");
    let identity = HostIdentity {
        host_id: host.host_id,
        owner: host.owner,
        fingerprint: Some([7; 32]),
    };
    let mounted = backend
        .mount_export(&identity, peer(4), created.mount_id)
        .await;
    assert!(mounted.is_ok(), "mount failed to admit: {mounted:?}");
}

#[tokio::test]
async fn scoped_dir_admitted() {
    use std::time::SystemTime;

    use aruna_core::credential_encryption::{CredentialEncryptionKey, EncryptedS3Secret};
    use aruna_core::document::DocumentTarget;
    use aruna_core::keyspaces::{AUTH_KEYSPACE, GROUP_KEYSPACE, USER_ACCESS_KEYSPACE};
    use aruna_core::structs::identity::auth::{Actor, PathRestriction, Permission};
    use aruna_core::structs::identity::group::{Group, GroupAuthorizationDocument};
    use aruna_core::structs::identity::realm::{
        RealmAuthorizationDocument, RealmConfigDocument, RealmNodeKind,
    };
    use aruna_core::structs::storage::blob::{
        BucketInfo, UserAccess, bucket_permission_path, never_expiry,
    };
    use aruna_core::structs::storage::vfs::DirectoryWitness;

    let backend = backend();
    let storage = &backend.context.storage_handle;
    let group_id = Ulid::from_parts(4, 1);
    let actor = Actor {
        node_id: backend.node_id,
        user_id: owner(),
        realm_id: backend.realm_id,
    };
    let mut config = RealmConfigDocument::new(backend.realm_id, Vec::new(), 1);
    config.ensure_node(backend.node_id, RealmNodeKind::Management);
    let target = DocumentTarget::RealmConfig {
        realm_id: backend.realm_id,
    };
    write_value(
        storage,
        target.storage_keyspace(),
        target.storage_key().to_vec(),
        config.to_bytes(&actor).expect("config encodes"),
    )
    .await;
    let realm_auth = RealmAuthorizationDocument::default_realm_doc(backend.realm_id);
    write_value(
        storage,
        AUTH_KEYSPACE,
        backend.realm_id.as_bytes().to_vec(),
        realm_auth.to_bytes(&actor).expect("realm auth encodes"),
    )
    .await;
    let group = Group {
        display_name: "team".to_string(),
        group_id,
        realm_id: backend.realm_id,
        roles: Default::default(),
        owner: owner(),
    };
    write_value(
        storage,
        GROUP_KEYSPACE,
        group_id.to_bytes().to_vec(),
        group.to_bytes(&actor).expect("group encodes"),
    )
    .await;
    let group_auth =
        GroupAuthorizationDocument::default_group_doc(owner(), backend.realm_id, group_id);
    write_value(
        storage,
        AUTH_KEYSPACE,
        group_id.to_bytes().to_vec(),
        group_auth.to_bytes(&actor).expect("group auth encodes"),
    )
    .await;
    let bucket = BucketInfo {
        group_id,
        created_at: SystemTime::UNIX_EPOCH,
        created_by: owner(),
        cors_configuration: None,
        storage_routing: Vec::new(),
        placement_policies: Vec::new(),
        placement_policy_generation: 0,
        compression: Default::default(),
        distribution: None,
    };
    write_value(
        storage,
        S3_BUCKET_KEYSPACE,
        b"study".to_vec(),
        bucket.to_bytes().expect("bucket encodes"),
    )
    .await;
    let root = bucket_permission_path(backend.realm_id, group_id, backend.node_id, "study");
    let access_key = Ulid::from_parts(9, 2).to_string();
    let mut access = UserAccess {
        access_key: access_key.clone(),
        user_identity: owner(),
        group_id,
        secret: EncryptedS3Secret::empty(),
        expiry: never_expiry(),
        path_restrictions: Some(vec![PathRestriction {
            pattern: format!("{root}/imaging/**"),
            permission: Permission::READ,
        }]),
        issued_by: *backend.node_id.as_bytes(),
        revoked_at: None,
        session: None,
    };
    let seal_key = CredentialEncryptionKey::random();
    access
        .encrypt_secret(&seal_key, "secret", [3u8; 24])
        .expect("secret seals");
    write_value(
        storage,
        USER_ACCESS_KEYSPACE,
        access_key.as_bytes().to_vec(),
        access.to_bytes().expect("access encodes"),
    )
    .await;
    let mut mount = binding(NfsMountTarget::for_bucket("study", 0).expect("bucket target"));
    mount.access_key = access_key;
    let marker = HandleIdentity::Directory(DirectoryWitness::Marker {
        life_id: Ulid::from_parts(5, 1),
    });
    assert_eq!(
        backend
            .admit_directory(&mount, "imaging", Some(&marker))
            .await,
        Ok(())
    );
    assert_eq!(
        backend
            .admit_directory(&mount, "other", Some(&marker))
            .await,
        Err(VfsError::Denied)
    );
}

#[tokio::test]
async fn zero_read_eof() {
    use std::time::SystemTime;

    use aruna_core::document::DocumentTarget;
    use aruna_core::keyspaces::{AUTH_KEYSPACE, GROUP_KEYSPACE, JOB_KEYSPACE};
    use aruna_core::structs::execution::job::input::{
        CapturedInput, CollisionPolicy, ComputeResources, ExecutionSpec, InputContent, InputMode,
        InputSelection, InputSource, JobPayload,
    };
    use aruna_core::structs::execution::job::local::{JobRecord, job_record_key};
    use aruna_core::structs::identity::auth::Actor;
    use aruna_core::structs::identity::group::{Group, GroupAuthorizationDocument};
    use aruna_core::structs::identity::realm::{
        RealmAuthorizationDocument, RealmConfigDocument, RealmNodeKind,
    };
    use aruna_core::structs::storage::blob::BucketInfo;

    let backend = backend();
    let storage = &backend.context.storage_handle;
    let group_id = Ulid::from_parts(4, 1);
    let actor = Actor {
        node_id: backend.node_id,
        user_id: owner(),
        realm_id: backend.realm_id,
    };
    let mut config = RealmConfigDocument::new(backend.realm_id, Vec::new(), 1);
    config.ensure_node(backend.node_id, RealmNodeKind::Management);
    let target = DocumentTarget::RealmConfig {
        realm_id: backend.realm_id,
    };
    write_value(
        storage,
        target.storage_keyspace(),
        target.storage_key().to_vec(),
        config.to_bytes(&actor).expect("config encodes"),
    )
    .await;
    let realm_auth = RealmAuthorizationDocument::default_realm_doc(backend.realm_id);
    write_value(
        storage,
        AUTH_KEYSPACE,
        backend.realm_id.as_bytes().to_vec(),
        realm_auth.to_bytes(&actor).expect("realm auth encodes"),
    )
    .await;
    let group = Group {
        display_name: "team".to_string(),
        group_id,
        realm_id: backend.realm_id,
        roles: Default::default(),
        owner: owner(),
    };
    write_value(
        storage,
        GROUP_KEYSPACE,
        group_id.to_bytes().to_vec(),
        group.to_bytes(&actor).expect("group encodes"),
    )
    .await;
    let group_auth =
        GroupAuthorizationDocument::default_group_doc(owner(), backend.realm_id, group_id);
    write_value(
        storage,
        AUTH_KEYSPACE,
        group_id.to_bytes().to_vec(),
        group_auth.to_bytes(&actor).expect("group auth encodes"),
    )
    .await;
    let bucket = BucketInfo {
        group_id,
        created_at: SystemTime::UNIX_EPOCH,
        created_by: owner(),
        cors_configuration: None,
        storage_routing: Vec::new(),
        placement_policies: Vec::new(),
        placement_policy_generation: 0,
        compression: Default::default(),
        distribution: None,
    };
    write_value(
        storage,
        S3_BUCKET_KEYSPACE,
        b"src".to_vec(),
        bucket.to_bytes().expect("bucket encodes"),
    )
    .await;

    let job_id = JobId::from_bytes([8; 16]);
    let input = InputSelection {
        source: InputSource::S3 {
            bucket: "src".to_string(),
            key: "data.bin".to_string(),
            version_id: None,
        },
        source_node_id: Some(backend.node_id),
        dest_key: "data.bin".to_string(),
        mode: InputMode::Mount,
        container_path: Some("/data.bin".to_string()),
        name: None,
        description: None,
    };
    let captured = CapturedInput {
        destination_key: "data.bin".to_string(),
        source_node_id: backend.node_id,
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
        owner(),
        backend.node_id,
        10,
        10,
        None,
    );
    record.captured_inputs.push(captured);
    write_value(
        storage,
        JOB_KEYSPACE,
        job_record_key(job_id).to_vec(),
        record.to_bytes().expect("job encodes"),
    )
    .await;

    let view = binding(NfsMountTarget::JobInputView { job_id });
    let caller = admitted(&backend, &view);
    let root = ObjectRef {
        mount_id: view.mount_id,
        object_id: aruna_ops_data::vfs::path::JOB_ROOT,
    };
    let file = backend
        .lookup(&caller, root, "data.bin")
        .await
        .expect("lookup view file");
    let before = backend
        .read(&caller, file, &IoState::Anonymous, 0, 0)
        .await
        .expect("zero read before eof");
    assert_eq!((before.data.len(), before.eof), (0, false));
    let at_end = backend
        .read(&caller, file, &IoState::Anonymous, 16, 0)
        .await
        .expect("zero read at eof");
    assert_eq!((at_end.data.len(), at_end.eof), (0, true));
}

#[test]
fn flush_pending_delete() {
    use aruna_core::structs::storage::vfs::{DetachReason, HandleKind};
    use aruna_core::vfs_effects::InstanceSummary;

    let base = InstanceSummary {
        instance_id: 1,
        key: "a".to_string(),
        kind: HandleKind::File,
        handle_id: Some(5),
        identity: HandleIdentity::File(FileIdentity::Committed {
            life_id: Ulid::from_parts(8, 2),
        }),
        logical_size: 4,
        base_limit: 4,
        dirty: true,
        delete_pending: true,
        disposition_owner: None,
        open_count: 2,
        writer_count: 1,
        detached: None,
        stage_id: None,
        generation: 0,
        change: 1,
        base_version: Some(Ulid::from_parts(8, 3)),
        edit_generation: 1,
        allows_delete: true,
        sealed_edit: None,
        draft: None,
        saving: false,
    };
    assert_eq!(must_flush(&base), Ok(true));

    let clean = InstanceSummary {
        dirty: false,
        ..base.clone()
    };
    assert_eq!(must_flush(&clean), Ok(false));

    let unlinked = InstanceSummary {
        detached: Some(DetachReason::Unlinked),
        ..base.clone()
    };
    assert_eq!(must_flush(&unlinked), Ok(false));

    let lost = InstanceSummary {
        detached: Some(DetachReason::LostLife),
        ..base
    };
    assert_eq!(must_flush(&lost), Err(NfsStat4::Stale));
}
