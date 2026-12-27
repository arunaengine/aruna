//! One bucket through SMB, NFS and S3 at once: publications seen by fresh and open handles, SMB
//! writes after an NFS rename, NFS deny modes and host revocation, and cold start recovery.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::BTreeSet;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use aruna_api::routes::storage::nfs::{MountView, StagePage};
use aruna_nfs::types::share;
use aruna_nfs::{ArunaNfsBackend, Caller, IoState, NfsBackend, NfsStat4, ObjectRef, OwnerKey};
use aruna_nfs::{AttributeChange, CreateMode, ShareRequest, StableHow};
use aruna_ops_data::vfs::recovery::{ColdStart, ColdStartOperation};
use aruna_ops_data::vfs::{BucketScopeOperation, DrainClosesOperation, SweepVfsOperation};
use aruna_runner::driver::{DriverContext, drive, node_routing};
use aruna_smb::{ArunaSmbBackend, Disposition, ObjectKind, OpenRequest, Scope, SmbBackend};
use aruna_smb::{WriteMode, WriteRequest, status};
use aruna_vfs::{VfsConfig, VfsHandle};
use reqwest::StatusCode;
use rustls::pki_types::CertificateDer;
use ulid::Ulid;

use super::nfs_client::{self, CREATOR, FILE_SYNC, NfsClient, READER, Share, UNSTABLE};
use super::smb_client::{DELETE, FILE_CREATE, FILE_OPEN, NOT_DIRECTORY, READ_ATTRIBUTES};
use super::smb_client::{READ_DATA, SmbClient, WRITER};
use super::{BUCKET, HostKey, Mounts, answered, drop_publishing, loopback_tls, server_tls};
use crate::shared::{S3Credentials, create_s3_credentials, revoke_s3_credentials, s3_client};
use crate::shared::{TestResult, WAIT_CAP, wait_until};

#[tokio::test]
async fn cross_protocol_mount() -> TestResult<()> {
    let mounts = Mounts::start(true, Some(loopback_tls())).await?;
    let result = cross_steps(&mounts).await;
    mounts.shutdown().await;
    result
}

async fn cross_steps(mounts: &Mounts) -> TestResult<()> {
    let smb_address = mounts.smb.ok_or("no SMB listener")?;
    let nfs_address = mounts.nfs.ok_or("no NFS listener")?;
    let (_, mount) = mounts.bind_host(&HostKey::generate()?).await?;
    let mut smb = SmbClient::login(smb_address, &mounts.keys, BUCKET).await?;
    let mut nfs = nfs_client::plain(nfs_address).await?;
    let root = nfs.export_root(&mount.mount_id).await?;

    let first = b"written and flushed over SMB".to_vec();
    let file = smb
        .open("shared.txt", WRITER, FILE_CREATE, NOT_DIRECTORY)
        .await?;
    smb.write(file, 0, &first).await?;
    smb.flush(file).await?;
    smb.close(file).await?;
    assert_eq!(
        nfs.read_file(&root, "shared.txt").await?,
        first,
        "NFS reads SMB bytes"
    );
    assert_eq!(mounts.get("shared.txt").await?, first, "S3 reads SMB bytes");

    // Storage reports the S3 head change, so both file servers serve the new version.
    let second = b"overwritten through S3 with a longer body".to_vec();
    mounts.put("shared.txt", &second).await?;
    assert_eq!(
        nfs.read_file(&root, "shared.txt").await?,
        second,
        "NFS sees the S3 write"
    );
    let reader = READ_DATA | READ_ATTRIBUTES;
    let file = smb
        .open("shared.txt", reader, FILE_OPEN, NOT_DIRECTORY)
        .await?;
    assert_eq!(
        smb.read_all(file, second.len()).await?,
        second,
        "SMB sees the S3 write"
    );
    smb.close(file).await?;

    // An NFS open that denies writers refuses an SMB writer until it closes.
    mounts.put("locked.txt", b"shared lock target").await?;
    let deny = Share {
        access: share::READ,
        deny: share::WRITE,
        create: false,
    };
    let (stateid, locked) = nfs.open(&root, "locked.txt", deny).await?;
    let refused = smb
        .create("locked.txt", WRITER, FILE_OPEN, NOT_DIRECTORY)
        .await?;
    assert_eq!(
        refused.status(),
        status::SHARING_VIOLATION,
        "the NFS deny mode holds"
    );
    nfs.close(&locked, &stateid).await?;
    let file = smb
        .open("locked.txt", WRITER, FILE_OPEN, NOT_DIRECTORY)
        .await?;
    smb.close(file).await?;
    Ok(())
}

#[tokio::test]
async fn smb_tracks_rename() -> TestResult<()> {
    let mounts = Mounts::start(true, Some(loopback_tls())).await?;
    let result = tracking_steps(&mounts).await;
    mounts.shutdown().await;
    result
}

async fn tracking_steps(mounts: &Mounts) -> TestResult<()> {
    let smb_address = mounts.smb.ok_or("no SMB listener")?;
    let nfs_address = mounts.nfs.ok_or("no NFS listener")?;
    let (_, mount) = mounts.bind_host(&HostKey::generate()?).await?;
    let mut smb = SmbClient::login(smb_address, &mounts.keys, BUCKET).await?;
    let mut nfs = nfs_client::plain(nfs_address).await?;
    let root = nfs.export_root(&mount.mount_id).await?;

    // An SMB writer keeps its open handle while NFS renames the committed file under it.
    mounts.put("before.txt", b"committed").await?;
    let file = smb
        .open("before.txt", WRITER, FILE_OPEN, NOT_DIRECTORY)
        .await?;
    nfs.rename((&root, "before.txt"), (&root, "after.txt"))
        .await?;
    let written = b"written through the handle opened before the rename".to_vec();
    smb.write(file, 0, &written).await?;
    smb.flush(file).await?;
    smb.close(file).await?;
    assert_eq!(
        mounts.get("after.txt").await?,
        written,
        "the SMB write publishes at the new name"
    );
    assert!(
        mounts.missing("before.txt").await,
        "the old name stays gone"
    );
    Ok(())
}

#[tokio::test]
async fn live_shared_opens() -> TestResult<()> {
    let (tls, authority) = server_tls()?;
    let mounts = Mounts::start(true, Some(tls)).await?;
    let result = live_steps(&mounts, &authority).await;
    mounts.shutdown().await;
    result
}

/// Whether an SMB writer open of `name` is granted now; a granted open is closed again.
async fn writer_opens(client: &mut SmbClient, name: &str) -> bool {
    match client.open(name, WRITER, FILE_OPEN, NOT_DIRECTORY).await {
        Ok(file) => client.close(file).await.is_ok(),
        Err(_) => false,
    }
}

async fn live_steps(mounts: &Mounts, authority: &CertificateDer<'static>) -> TestResult<()> {
    let smb_address = mounts.smb.ok_or("no SMB listener")?;
    let nfs_address = mounts.nfs.ok_or("no NFS listener")?;
    let host = HostKey::generate()?;
    let (enrolled, mount) = mounts.bind_host(&host).await?;
    let mut smb = SmbClient::login(smb_address, &mounts.keys, BUCKET).await?;
    let stream = nfs_client::secure(nfs_address, authority, &host).await?;
    let mut nfs = NfsClient::start(stream).await?;
    let root = nfs.export_root(&mount.mount_id).await?;

    // An NFS reader kept open across an SMB FLUSH reads the published bytes without reopening.
    let first = b"committed before either open".to_vec();
    mounts.put("live.txt", &first).await?;
    let (reader, live) = nfs.open(&root, "live.txt", READER).await?;
    assert_eq!(nfs.read(&live, &reader).await?, first, "NFS reads the base");
    let second = b"written over SMB while the NFS handle stays open".to_vec();
    let file = smb
        .open("live.txt", WRITER, FILE_OPEN, NOT_DIRECTORY)
        .await?;
    smb.write(file, 0, &second).await?;
    smb.flush(file).await?;
    assert_eq!(
        nfs.read(&live, &reader).await?,
        second,
        "the open NFS handle reads the SMB publication"
    );
    smb.close(file).await?;
    nfs.close(&live, &reader).await?;
    assert_eq!(mounts.get("live.txt").await?, second, "S3 reads SMB bytes");

    // An NFS create that denies writers keeps that deny mode against SMB until it closes.
    let creator = Share {
        access: share::BOTH,
        deny: share::WRITE,
        create: true,
    };
    let (stateid, fresh) = nfs.open(&root, "fresh.txt", creator).await?;
    nfs.write(&fresh, &stateid, b"created over NFS", UNSTABLE)
        .await?;
    let refused = smb
        .create("fresh.txt", WRITER, FILE_OPEN, NOT_DIRECTORY)
        .await?;
    assert_eq!(
        refused.status(),
        status::SHARING_VIOLATION,
        "the NFS create keeps its deny mode"
    );
    nfs.close(&fresh, &stateid).await?;
    assert!(
        writer_opens(&mut smb, "fresh.txt").await,
        "SMB writes after the close"
    );

    // Revoking the host ends its connection and releases its deny-write open for SMB.
    let holder = Share {
        access: share::READ,
        deny: share::WRITE,
        create: false,
    };
    nfs.open(&root, "fresh.txt", holder).await?;
    assert!(
        !writer_opens(&mut smb, "fresh.txt").await,
        "the NFS deny mode holds"
    );
    mounts.revoke_host(&enrolled.host_id).await?;
    assert!(
        nfs.closed().await,
        "host revocation closes the NFS connection"
    );
    let smb = tokio::sync::Mutex::new(smb);
    let shared = &smb;
    wait_until(
        "an SMB writer opens the file a revoked NFS host held",
        WAIT_CAP,
        move || async move { writer_opens(&mut *shared.lock().await, "fresh.txt").await },
    )
    .await
}

/// The CREATE option `FILE_DELETE_ON_CLOSE`, which removes the file at its last close.
const DELETE_ON_CLOSE: u32 = 0x0000_1000;

#[tokio::test]
async fn nfs_finishes_delete() -> TestResult<()> {
    let mounts = Mounts::start(true, Some(loopback_tls())).await?;
    let result = finish_steps(&mounts).await;
    mounts.shutdown().await;
    result
}

/// An SMB delete-on-close under an implicit directory waits for an NFS reader that stays open,
/// and the final NFS close removes the child while preserving the parent marker.
async fn finish_steps(mounts: &Mounts) -> TestResult<()> {
    let smb_address = mounts.smb.ok_or("no SMB listener")?;
    let nfs_address = mounts.nfs.ok_or("no NFS listener")?;
    let (_, mount) = mounts.bind_host(&HostKey::generate()?).await?;
    let mut smb = SmbClient::login(smb_address, &mounts.keys, BUCKET).await?;
    let mut nfs = nfs_client::plain(nfs_address).await?;
    let root = nfs.export_root(&mount.mount_id).await?;

    mounts
        .put("implicit/cross.txt", b"deleted across protocols")
        .await?;
    let dir = nfs.lookup(&root, "implicit").await?;
    let (reader, file) = nfs.open(&dir, "cross.txt", READER).await?;
    let access = DELETE | READ_ATTRIBUTES;
    let options = NOT_DIRECTORY | DELETE_ON_CLOSE;
    let doomed = smb
        .open("implicit\\cross.txt", access, FILE_OPEN, options)
        .await?;
    smb.close(doomed).await?;
    assert!(
        mounts.exists("implicit/cross.txt").await,
        "the open NFS reader keeps the object"
    );
    nfs.close(&file, &reader).await?;
    assert!(
        mounts.missing("implicit/cross.txt").await,
        "the final NFS close removed the object"
    );
    assert!(
        mounts.exists("implicit/").await,
        "the final NFS close preserved the implicit parent marker"
    );
    Ok(())
}

#[tokio::test]
async fn ro_nfs_deletes() -> TestResult<()> {
    let mounts = Mounts::start(true, Some(loopback_tls())).await?;
    let result = ro_steps(&mounts).await;
    mounts.shutdown().await;
    result
}

/// An SMB delete-on-close waits for a reader on a read-only NFS mount, and that reader's final
/// close completes the authorized delete while preserving the implicit parent marker.
async fn ro_steps(mounts: &Mounts) -> TestResult<()> {
    let smb_address = mounts.smb.ok_or("no SMB listener")?;
    let nfs_address = mounts.nfs.ok_or("no NFS listener")?;
    mounts.put("implicit/ro.txt", b"delete from ro nfs").await?;
    let (_, mount) = mounts.bind_ro_host(&HostKey::generate()?).await?;
    let mut nfs = nfs_client::plain(nfs_address).await?;
    let root = nfs.export_root(&mount.mount_id).await?;
    let dir = nfs.lookup(&root, "implicit").await?;
    let (reader, file) = nfs.open(&dir, "ro.txt", READER).await?;
    let mut smb = SmbClient::login(smb_address, &mounts.keys, BUCKET).await?;
    let access = DELETE | READ_ATTRIBUTES;
    let options = NOT_DIRECTORY | DELETE_ON_CLOSE;
    let doomed = smb
        .open("implicit\\ro.txt", access, FILE_OPEN, options)
        .await?;
    smb.close(doomed).await?;
    assert!(
        mounts.exists("implicit/ro.txt").await,
        "the open read-only NFS reader keeps the object"
    );
    nfs.close(&file, &reader).await?;
    assert!(
        mounts.missing("implicit/ro.txt").await,
        "the final read-only NFS close completed the SMB delete"
    );
    assert!(
        mounts.exists("implicit/").await,
        "the final read-only NFS close preserved the implicit parent marker"
    );
    Ok(())
}

#[tokio::test]
async fn revoked_nfs_deletes() -> TestResult<()> {
    let mounts = Mounts::start(true, Some(loopback_tls())).await?;
    let result = revoked_steps(&mounts).await;
    mounts.shutdown().await;
    result
}

/// An SMB delete-on-close waits for an NFS reader whose binding is then deleted, and the
/// revoked reader's close completes the delete while preserving the implicit parent marker.
async fn revoked_steps(mounts: &Mounts) -> TestResult<()> {
    let smb_address = mounts.smb.ok_or("no SMB listener")?;
    let nfs_address = mounts.nfs.ok_or("no NFS listener")?;
    mounts
        .put("implicit/revoked.txt", b"revoked close delete")
        .await?;
    let (_, mount) = mounts.bind_host(&HostKey::generate()?).await?;
    let mut nfs = nfs_client::plain(nfs_address).await?;
    let root = nfs.export_root(&mount.mount_id).await?;
    let dir = nfs.lookup(&root, "implicit").await?;
    let (reader, file) = nfs.open(&dir, "revoked.txt", READER).await?;
    let mut smb = SmbClient::login(smb_address, &mounts.keys, BUCKET).await?;
    let access = DELETE | READ_ATTRIBUTES;
    let options = NOT_DIRECTORY | DELETE_ON_CLOSE;
    let doomed = smb
        .open("implicit\\revoked.txt", access, FILE_OPEN, options)
        .await?;
    smb.close(doomed).await?;
    assert!(
        mounts.exists("implicit/revoked.txt").await,
        "the open NFS reader keeps the object"
    );
    // Deleting the binding revokes its open, which the server ends without publishing.
    let route = mounts.nfs_route(&format!("mounts/{}", mount.mount_id));
    let request = reqwest::Client::new()
        .delete(route)
        .bearer_auth(&mounts.token);
    answered(request, StatusCode::NO_CONTENT).await?;
    // The revocation cleanup may end the same open first, so this close may be refused.
    let _ = nfs.close(&file, &reader).await;
    wait_until(
        "the revoked NFS reader's close completes the SMB delete",
        WAIT_CAP,
        || mounts.missing("implicit/revoked.txt"),
    )
    .await?;
    assert!(
        mounts.exists("implicit/").await,
        "the revoked NFS close preserved the implicit parent marker"
    );
    Ok(())
}

#[tokio::test]
async fn cold_start_recovery() -> TestResult<()> {
    let mounts = Mounts::start(false, Some(loopback_tls())).await?;
    let result = recovery_steps(&mounts).await;
    mounts.shutdown().await;
    result
}

/// The checkpoint files `chk-<stage>-<generation>.bin` in `stage_dir` and their stage ids.
pub(super) fn checkpoints(stage_dir: &Path) -> TestResult<Vec<(PathBuf, Ulid)>> {
    let mut found = Vec::new();
    for entry in std::fs::read_dir(stage_dir)? {
        let path = entry?.path();
        let name = path
            .file_name()
            .and_then(|name| name.to_str())
            .unwrap_or_default();
        let stem = name
            .strip_prefix("chk-")
            .and_then(|rest| rest.strip_suffix(".bin"));
        if let Some((stage, _)) = stem.and_then(|stem| stem.split_once('-')) {
            let stage_id = Ulid::from_string(stage)?;
            found.push((path, stage_id));
        }
    }
    Ok(found)
}

/// Opens a fresh file server state on the seed's stage folder, as a restarted node does, and
/// runs the startup recovery against the seed's storage.
pub(super) async fn cold_start(
    mounts: &Mounts,
    stage_dir: &Path,
) -> TestResult<(DriverContext, ColdStart)> {
    let vfs = VfsHandle::open(VfsConfig {
        stage_dir: stage_dir.to_path_buf(),
        node_stage_bytes: 1 << 30,
        group_stage_bytes: 1 << 28,
    })?;
    let context = DriverContext {
        vfs_handle: Some(vfs),
        ..mounts.seed.context.as_ref().clone()
    };
    let cold =
        ColdStartOperation::new().with_admission(mounts.seed.realm_id, mounts.seed.net.node_id());
    let report = drive(cold, &context).await?;
    Ok((context, report))
}

async fn recovery_steps(mounts: &Mounts) -> TestResult<()> {
    let address = mounts.nfs.ok_or("no NFS listener")?;
    let stage_dir = mounts
        .seed
        .vfs_stage
        .clone()
        .ok_or("the seed has no stage folder")?;
    let (_, mount) = mounts.bind_host(&HostKey::generate()?).await?;
    let mut client = nfs_client::plain(address).await?;
    let root = client.export_root(&mount.mount_id).await?;
    // A stable write of an open, unpublished file leaves a live durable checkpoint.
    let staged = b"staged bytes that outlive a restart".to_vec();
    let (stateid, file) = client.open(&root, "draft.bin", CREATOR).await?;
    client.write(&file, &stateid, &staged, FILE_SYNC).await?;
    let written = checkpoints(&stage_dir)?;
    let stage_id = written.first().map(|(_, stage_id)| *stage_id);
    let stage_id = stage_id.ok_or("the stable write left no checkpoint file")?;
    assert!(
        written.iter().all(|(_, other)| *other == stage_id),
        "one stage was written"
    );

    let (_, report) = cold_start(mounts, &stage_dir).await?;
    assert!(
        report.corrupt.is_empty(),
        "intact checkpoints recover: {report:?}"
    );
    assert!(
        report.restored >= 1,
        "the live stage is restored: {report:?}"
    );

    for (path, _) in checkpoints(&stage_dir)? {
        std::fs::write(path, b"not a checkpoint")?;
    }
    let (_, report) = cold_start(mounts, &stage_dir).await?;
    assert!(
        report.corrupt.contains(&stage_id),
        "startup fails closed: {report:?}"
    );
    Ok(())
}

#[tokio::test]
async fn restored_file_published() -> TestResult<()> {
    let mounts = Mounts::start(false, Some(loopback_tls())).await?;
    let result = restored_steps(&mounts).await;
    mounts.shutdown().await;
    result
}

/// An NFS client writes a file for good and does not come back after a restart to close it. The
/// sweep then publishes the file, so S3 has what the mounts show.
async fn restored_steps(mounts: &Mounts) -> TestResult<()> {
    let address = mounts.nfs.ok_or("no NFS listener")?;
    let stage_dir = mounts.seed.vfs_stage.clone().ok_or("no stage folder")?;
    let (_, mount) = mounts.bind_host(&HostKey::generate()?).await?;
    let mut client = nfs_client::plain(address).await?;
    let root = client.export_root(&mount.mount_id).await?;
    let (stateid, file) = client.open(&root, "draft.bin", CREATOR).await?;
    client.write(&file, &stateid, b"written", FILE_SYNC).await?;
    let (context, report) = cold_start(mounts, &stage_dir).await?;
    assert_eq!(report.restored, 1, "{report:?}");
    let serving = (mounts.seed.net.node_id(), mounts.seed.realm_id);
    let sweep =
        |now_ms| SweepVfsOperation::new(now_ms, None, Some(serving), node_routing(&context));
    let now_ms = aruna_clock::unix_timestamp_millis();
    drive(sweep(now_ms), &context).await?;
    assert!(mounts.missing("draft.bin").await, "its client may return");
    drive(sweep(now_ms + 60 * 60 * 1000), &context).await?;
    assert!(
        mounts.exists("draft.bin").await,
        "nobody published the file"
    );
    assert_eq!(mounts.get("draft.bin").await?, b"written");
    Ok(())
}

#[tokio::test]
async fn reader_keeps_stage() -> TestResult<()> {
    let mounts = Mounts::start(false, Some(loopback_tls())).await?;
    let result = reader_steps(&mounts, false, &[false, false, true]).await;
    mounts.shutdown().await;
    result
}

#[tokio::test]
async fn reader_leaves_writer() -> TestResult<()> {
    let mounts = Mounts::start(false, Some(loopback_tls())).await?;
    let result = reader_steps(&mounts, true, &[false]).await;
    mounts.shutdown().await;
    result
}

#[tokio::test]
async fn revoked_leaves_writer() -> TestResult<()> {
    let mounts = Mounts::start(false, Some(loopback_tls())).await?;
    let result = reader_steps(&mounts, true, &[true]).await;
    mounts.shutdown().await;
    result
}

/// After a restart a file still holds a writer's acknowledged, unpublished bytes. Reading it
/// through a read-only mount leaves them in the folder, also when an SMB user is `editing` the
/// file. Each of the `closes` says whether the mount is revoked before it.
async fn reader_steps(mounts: &Mounts, editing: bool, closes: &[bool]) -> TestResult<()> {
    let address = mounts.nfs.ok_or("no NFS listener")?;
    let stage_dir = mounts.seed.vfs_stage.clone().ok_or("no stage folder")?;
    let (_, mount) = mounts.bind_host(&HostKey::generate()?).await?;
    let mut writer = nfs_client::plain(address).await?;
    let root = writer.export_root(&mount.mount_id).await?;
    let mut staged = b"acknowledged before the restart".to_vec();
    let (stateid, file) = writer.open(&root, "draft.bin", CREATOR).await?;
    writer.write(&file, &stateid, &staged, FILE_SYNC).await?;
    let (context, report) = cold_start(mounts, &stage_dir).await?;
    assert_eq!(report.restored, 1, "{report:?}");

    let (host, mount) = mounts.bind_ro_host(&HostKey::generate()?).await?;
    let context = Arc::new(context);
    let (backend, caller) = mounts.nfs_caller(context.clone(), &mount).await?;
    let (smb, scope) = mounts.smb_caller(context).await?;
    let mut edit = None;
    if editing {
        edit = Some(smb_edit(&smb, &scope, "draft.bin", (0, b"ACK")).await?);
        staged[..3].copy_from_slice(b"ACK");
    }
    let root = ObjectRef {
        mount_id: caller.export.mount_id,
        object_id: caller.export.root,
    };
    let owner = OwnerKey {
        client_id: 1,
        owner: b"reader"[..].into(),
    };
    let request = ShareRequest {
        owner: owner.clone(),
        access: share::READ,
        deny: 0,
    };
    let state = IoState::Open {
        owner: owner.clone(),
        lock_owner: None,
    };
    let failed = |status: NfsStat4| format!("the NFS call failed: {status:?}");
    for revoked in closes.iter().copied() {
        let found = backend.lookup(&caller, root, "draft.bin").await;
        let object = found.map_err(failed)?;
        let opened = backend.open(&caller, object, &request).await;
        opened.map_err(failed)?;
        let read = backend.read(&caller, object, &state, 0, 1024).await;
        assert_eq!(read.map_err(failed)?.data, staged);
        if revoked {
            mounts.revoke_host(&host.host_id).await?;
        }
        assert_eq!(backend.close(&caller, object, &owner).await, Ok(()));
        let kept = kept_stages(mounts).await?;
        assert!(kept.is_empty(), "the bytes left the folder: {kept:?}");
    }
    if let Some(handle) = edit {
        smb.close(&scope, handle).await?;
        assert_eq!(mounts.get("draft.bin").await?, staged);
    }
    Ok(())
}

#[tokio::test]
async fn replaced_base_frees() -> TestResult<()> {
    let mounts = Mounts::start(true, None).await?;
    let result = replaced_steps(&mounts).await;
    mounts.shutdown().await;
    result
}

/// The name and reason of every stage recovery keeps for the test bucket.
pub(super) async fn kept_stages(mounts: &Mounts) -> TestResult<Vec<String>> {
    kept_for(mounts, &mounts.keys).await
}

/// [`kept_stages`] as the holder of `keys` lists them.
async fn kept_for(mounts: &Mounts, keys: &S3Credentials) -> TestResult<Vec<String>> {
    let route = format!(
        "{}/api/v1/data/buckets/{BUCKET}/nfs/stages?access_key={}",
        mounts.seed.base_url, keys.access_key_id
    );
    let request = reqwest::Client::new().get(route).bearer_auth(&mounts.token);
    let kept: StagePage = answered(request, StatusCode::OK).await?.json().await?;
    let kept = kept.items.into_iter();
    let kept = kept.map(|stage| format!("{}: {}", stage.key, stage.reason.unwrap_or_default()));
    Ok(kept.collect())
}

/// Whether a fresh SMB reader of `name` gets `data`.
async fn smb_shows(client: &mut SmbClient, name: &str, data: &[u8]) -> bool {
    let access = READ_DATA | READ_ATTRIBUTES;
    let Ok(file) = client.open(name, access, FILE_OPEN, NOT_DIRECTORY).await else {
        return false;
    };
    let read = client.read_all(file, data.len()).await;
    client.close(file).await.is_ok() && read.is_ok_and(|read| read == data)
}

/// Creates `name` over SMB, writes `data` unless it is empty, and moves it to `target` if named.
async fn smb_creates(
    client: &mut SmbClient,
    (name, target): (&str, Option<&str>),
    data: &[u8],
) -> TestResult<()> {
    let file = (client.open(name, WRITER, FILE_CREATE, NOT_DIRECTORY)).await?;
    if !data.is_empty() {
        client.write(file, 0, data).await?;
    }
    if let Some(target) = target {
        client.rename(file, target, false).await?;
    }
    client.close(file).await
}

// The share shows an upload over S3 also for a file that was saved over the share before.
#[tokio::test]
async fn upload_after_save() -> TestResult<()> {
    let mounts = Mounts::start(true, None).await?;
    let result = upload_steps(&mounts).await;
    mounts.shutdown().await;
    result
}

async fn upload_steps(mounts: &Mounts) -> TestResult<()> {
    let address = mounts.smb.ok_or("no SMB listener")?;
    let mut client = SmbClient::login(address, &mounts.keys, BUCKET).await?;
    for (name, data) in [("saved.txt", b"saved".as_slice()), ("empty.txt", b"")] {
        smb_creates(&mut client, (name, None), data).await?;
        assert_eq!(mounts.get(name).await?, data);
        mounts.put(name, b"uploaded over S3").await?;
        let shown = smb_shows(&mut client, name, b"uploaded over S3").await;
        assert!(shown, "{name} still shows the save");
    }
    Ok(())
}

// A new file may take the name of a deleted one before it is saved.
#[tokio::test]
async fn rename_onto_deleted() -> TestResult<()> {
    let mounts = Mounts::start(true, None).await?;
    let result = onto_steps(&mounts).await;
    mounts.shutdown().await;
    result
}

async fn onto_steps(mounts: &Mounts) -> TestResult<()> {
    let address = mounts.smb.ok_or("no SMB listener")?;
    let mut client = SmbClient::login(address, &mounts.keys, BUCKET).await?;
    for (name, data) in [("saved.txt", b"saved".as_slice()), ("empty.txt", b"")] {
        mounts.put(name, b"old").await?;
        mounts.delete(name).await?;
        smb_creates(&mut client, ("new.txt", Some(name)), data).await?;
        assert_eq!(mounts.get(name).await?, data, "{name}");
    }
    Ok(())
}

/// An SMB edit whose file S3 replaced meanwhile is refused and kept for recovery; the share then
/// shows the S3 version, and the next edit of the file is saved again.
async fn replaced_steps(mounts: &Mounts) -> TestResult<()> {
    let address = mounts.smb.ok_or("no SMB listener")?;
    let stage_dir = mounts.seed.vfs_stage.clone().ok_or("no stage folder")?;
    mounts.put("shared.txt", b"first version").await?;
    let mut client = SmbClient::login(address, &mounts.keys, BUCKET).await?;
    let file = client
        .open("shared.txt", WRITER, FILE_OPEN, NOT_DIRECTORY)
        .await?;
    let newer = b"NEWER version";
    mounts.put("shared.txt", newer).await?;
    client.write(file, 0, b"EDIT!").await?;
    assert!(
        client.close(file).await.is_err(),
        "the close reports the refused edit"
    );
    let client = tokio::sync::Mutex::new(client);
    let shared = &client;
    wait_until(
        "the share shows the version S3 wrote",
        WAIT_CAP,
        move || async move { smb_shows(&mut *shared.lock().await, "shared.txt", newer).await },
    )
    .await?;
    assert_eq!(kept_stages(mounts).await?, ["shared.txt: lost_life"]);
    let files = checkpoints(&stage_dir)?;
    let (path, _) = files.first().ok_or("the edit left no checkpoint")?;
    assert_eq!(std::fs::read(path)?, b"EDIT! version");

    let mut client = client.into_inner();
    let file = client
        .open("shared.txt", WRITER, FILE_OPEN, NOT_DIRECTORY)
        .await?;
    client.write(file, 0, b"SAVED").await?;
    client.close(file).await?;
    assert_eq!(mounts.get("shared.txt").await?, b"SAVED version");
    Ok(())
}

#[tokio::test]
async fn stopped_close_retains() -> TestResult<()> {
    let mounts = Mounts::start(true, None).await?;
    let result = stopped_steps(&mounts).await;
    mounts.shutdown().await;
    result
}

/// A server that stops while the CLOSE of an edit publishes still hands the edit to recovery
/// when S3 replaced its file.
async fn stopped_steps(mounts: &Mounts) -> TestResult<()> {
    let address = mounts.smb.ok_or("no SMB listener")?;
    mounts.put("shared.txt", b"first version").await?;
    let mut client = SmbClient::login(address, &mounts.keys, BUCKET).await?;
    let file = client
        .open("shared.txt", WRITER, FILE_OPEN, NOT_DIRECTORY)
        .await?;
    client.write(file, 0, b"EDIT!").await?;
    mounts.put("shared.txt", b"NEWER version").await?;
    drop_publishing(&mounts.seed.context, client.close(file)).await?;
    let server = mounts.handles.0.as_ref().ok_or("no SMB server")?;
    server.abort();
    wait_until("recovery keeps the edit", WAIT_CAP, || async {
        let kept = kept_stages(mounts).await;
        kept.is_ok_and(|kept| kept == ["shared.txt: lost_life"])
    })
    .await
}

/// Opens `name` over SMB, writes `data` at its offset and leaves the file open.
pub(super) async fn smb_edit(
    smb: &ArunaSmbBackend,
    scope: &Scope,
    name: &str,
    (offset, data): (u64, &'static [u8]),
) -> TestResult<u64> {
    let request = OpenRequest {
        path: name.to_string(),
        disposition: Disposition::Open,
        kind: Some(ObjectKind::File),
        granted: WRITER,
        share_access: 7,
        delete_on_close: false,
    };
    let handle = smb.open(scope, request).await?.handle;
    let edit = WriteRequest {
        offset: Some(offset),
        data: data.into(),
        mode: WriteMode::Overwrite,
        through: false,
    };
    smb.write(scope, handle, edit).await?;
    Ok(handle)
}

#[tokio::test]
async fn newest_edit_retained() -> TestResult<()> {
    let mounts = Mounts::start(false, Some(loopback_tls())).await?;
    let result = newest_steps(&mounts).await;
    mounts.shutdown().await;
    result
}

/// After a restart an SMB user edits a file that still holds a writer's unpublished bytes, and
/// S3 replaces it before the close: recovery keeps the file with the last edit.
async fn newest_steps(mounts: &Mounts) -> TestResult<()> {
    let address = mounts.nfs.ok_or("no NFS listener")?;
    let stage_dir = mounts.seed.vfs_stage.clone().ok_or("no stage folder")?;
    mounts.put("draft.bin", b"first version").await?;
    let (_, mount) = mounts.bind_host(&HostKey::generate()?).await?;
    let mut writer = nfs_client::plain(address).await?;
    let root = writer.export_root(&mount.mount_id).await?;
    let (stateid, file) = writer.open(&root, "draft.bin", CREATOR).await?;
    writer.write(&file, &stateid, b"saved", FILE_SYNC).await?;
    let (context, report) = cold_start(mounts, &stage_dir).await?;
    assert_eq!(report.restored, 1, "{report:?}");

    let context = Arc::new(context);
    let (smb, scope) = mounts.smb_caller(context.clone()).await?;
    let handle = smb_edit(&smb, &scope, "draft.bin", (6, b"EDIT")).await?;
    mounts.put("draft.bin", b"newer version").await?;
    let closed = smb.close(&scope, handle).await;
    assert!(closed.is_err(), "the close reports the refused edit");
    assert_eq!(kept_stages(mounts).await?, ["draft.bin: lost_life"]);
    let files = checkpoints(&stage_dir)?;
    let (path, _) = files.first().ok_or("the edit left no checkpoint")?;
    assert_eq!(std::fs::read(path)?, b"saved EDITion");
    Ok(())
}

#[tokio::test]
async fn old_reader_keeps() -> TestResult<()> {
    let mounts = Mounts::start(false, None).await?;
    let result = old_reader_steps(&mounts).await;
    mounts.shutdown().await;
    result
}

/// An NFS reader still holds the file as it was before a refused SMB edit left it. Its close
/// does not touch what a new NFS writer has saved in the same file since.
async fn old_reader_steps(mounts: &Mounts) -> TestResult<()> {
    let context = mounts.seed.context.clone();
    mounts.put("shared.txt", b"first version").await?;
    let (_, mount) = mounts.bind_host(&HostKey::generate()?).await?;
    let (nfs, caller) = mounts.nfs_caller(context.clone(), &mount).await?;
    let (smb, scope) = mounts.smb_caller(context).await?;
    let failed = |status: NfsStat4| format!("the NFS call failed: {status:?}");
    let root = ObjectRef {
        mount_id: caller.export.mount_id,
        object_id: caller.export.root,
    };
    let found = nfs.lookup(&caller, root, "shared.txt").await;
    let object = found.map_err(failed)?;
    let request = |owner: &'static [u8], access| ShareRequest {
        owner: OwnerKey {
            client_id: 1,
            owner: owner.into(),
        },
        access,
        deny: 0,
    };
    let reader = request(b"reader", share::READ);
    let opened = nfs.open(&caller, object, &reader).await;
    opened.map_err(failed)?;
    let handle = smb_edit(&smb, &scope, "shared.txt", (0, b"EDIT!")).await?;
    mounts.put("shared.txt", b"NEWER version").await?;
    let closed = smb.close(&scope, handle).await;
    assert!(closed.is_err(), "the close reports the refused edit");
    wait_until("recovery keeps the edit", WAIT_CAP, || async {
        let kept = kept_stages(mounts).await;
        kept.is_ok_and(|kept| kept == ["shared.txt: lost_life"])
    })
    .await?;

    let writer = request(b"writer", share::BOTH);
    let opened = nfs.open(&caller, object, &writer).await;
    opened.map_err(failed)?;
    let state = IoState::Open {
        owner: writer.owner.clone(),
        lock_owner: None,
    };
    let data = b"SAVED"[..].into();
    let saved = nfs.write(&caller, object, &state, 0, data, StableHow::FileSync);
    saved.await.map_err(failed)?;
    assert_eq!(nfs.close(&caller, object, &reader.owner).await, Ok(()));
    assert_eq!(kept_stages(mounts).await?, ["shared.txt: lost_life"]);
    assert_eq!(nfs.close(&caller, object, &writer.owner).await, Ok(()));
    assert_eq!(mounts.get("shared.txt").await?, b"SAVED version");
    Ok(())
}

#[tokio::test]
async fn revoked_host_saved() -> TestResult<()> {
    let mounts = Mounts::start(false, None).await?;
    let result = revoked_writer_steps(&mounts, Some(b"saved"), (true, false)).await;
    mounts.shutdown().await;
    result
}

#[tokio::test]
async fn revoked_key_saved() -> TestResult<()> {
    let mounts = Mounts::start(false, None).await?;
    let result = revoked_writer_steps(&mounts, Some(b"saved"), (false, true)).await;
    mounts.shutdown().await;
    result
}

#[tokio::test]
async fn revoked_both_saved() -> TestResult<()> {
    let mounts = Mounts::start(false, None).await?;
    let result = revoked_writer_steps(&mounts, Some(b"saved"), (true, true)).await;
    mounts.shutdown().await;
    result
}

#[tokio::test]
async fn open_host_saved() -> TestResult<()> {
    let mounts = Mounts::start(false, None).await?;
    let result = revoked_writer_steps(&mounts, None, (true, false)).await;
    mounts.shutdown().await;
    result
}

#[tokio::test]
async fn open_key_saved() -> TestResult<()> {
    let mounts = Mounts::start(false, None).await?;
    let result = revoked_writer_steps(&mounts, None, (false, true)).await;
    mounts.shutdown().await;
    result
}

#[tokio::test]
async fn open_both_saved() -> TestResult<()> {
    let mounts = Mounts::start(false, None).await?;
    let result = revoked_writer_steps(&mounts, None, (true, true)).await;
    mounts.shutdown().await;
    result
}

#[tokio::test]
async fn shared_save_continues() -> TestResult<()> {
    let mounts = Mounts::start(false, None).await?;
    let result = shared_save_steps(&mounts, false).await;
    mounts.shutdown().await;
    result
}

#[tokio::test]
async fn refused_save_reported() -> TestResult<()> {
    let mounts = Mounts::start(false, None).await?;
    let result = shared_save_steps(&mounts, true).await;
    mounts.shutdown().await;
    result
}

/// An SMB user saves into a file that an NFS writer only holds open. The close publishes the
/// save, or reports it when the key of the user is `refused`; the writer goes on with its bytes.
async fn shared_save_steps(mounts: &Mounts, refused: bool) -> TestResult<()> {
    mounts.put("shared.txt", b"first version").await?;
    let (_, mount) = mounts.bind_host(&HostKey::generate()?).await?;
    let context = mounts.seed.context.clone();
    let (nfs, caller, object, owner) = nfs_writer(mounts, context.clone(), &mount, None).await?;
    let (smb, scope, keys) = other_user(mounts, context).await?;
    let handle = smb_edit(&smb, &scope, "shared.txt", (6, b"EDIT")).await?;
    if refused {
        let (route, token) = (&mounts.seed.base_url, &mounts.token);
        revoke_s3_credentials(route, token, &keys.access_key_id).await?;
    }
    let closed = smb.close(&scope, handle).await;
    assert_eq!(closed.is_err(), refused, "{closed:?}");
    let published: &[u8] = if refused {
        b"first version"
    } else {
        b"first EDITion"
    };
    assert_eq!(mounts.get("shared.txt").await?, published);

    let failed = |status: NfsStat4| format!("the NFS call failed: {status:?}");
    let state = IoState::Open {
        owner: owner.clone(),
        lock_owner: None,
    };
    let read = nfs.read(&caller, object, &state, 0, 64).await;
    assert_eq!(read.map_err(failed)?.data, b"first EDITion"[..]);
    let data = b"saved"[..].into();
    let saved = nfs.write(&caller, object, &state, 0, data, StableHow::FileSync);
    saved.await.map_err(failed)?;
    assert_eq!(nfs.close(&caller, object, &owner).await, Ok(()));
    assert_eq!(mounts.get("shared.txt").await?, b"saved EDITion");
    Ok(())
}

#[tokio::test]
async fn lost_edit_reported() -> TestResult<()> {
    let mounts = Mounts::start(false, None).await?;
    let result = lost_edit_steps(&mounts, false, false).await;
    mounts.shutdown().await;
    result
}

#[tokio::test]
async fn last_edit_reported() -> TestResult<()> {
    let mounts = Mounts::start(false, None).await?;
    let result = lost_edit_steps(&mounts, true, false).await;
    mounts.shutdown().await;
    result
}

#[tokio::test]
async fn kept_edit_reported() -> TestResult<()> {
    let mounts = Mounts::start(false, None).await?;
    let result = lost_edit_steps(&mounts, false, true).await;
    mounts.shutdown().await;
    result
}

/// Two NFS mounts share an access key that is revoked while an SMB user edits their file. The
/// first close then takes the file off its name, so the user learns that the edit is not saved,
/// also as the `last` writer, or when a COMMIT has `kept` the edit for recovery.
async fn lost_edit_steps(mounts: &Mounts, last: bool, kept: bool) -> TestResult<()> {
    mounts.put("shared.txt", b"first version").await?;
    let context = mounts.seed.context.clone();
    let mut writers = Vec::new();
    for data in [Some(&b"saved"[..]), None] {
        let (_, mount) = mounts.bind_host(&HostKey::generate()?).await?;
        writers.push(nfs_writer(mounts, context.clone(), &mount, data).await?);
    }
    let (smb, scope, _) = other_user(mounts, context).await?;
    let handle = smb_edit(&smb, &scope, "shared.txt", (6, b"EDIT")).await?;
    if kept {
        let (nfs, caller, object, _) = &writers[0];
        let committed = nfs.commit(caller, *object, 0, 0).await;
        committed.map_err(|status| format!("the NFS call failed: {status:?}"))?;
    }
    mounts.revoke_key().await?;
    for (nfs, caller, object, owner) in writers.iter().take(if last { 2 } else { 1 }) {
        // The answer to a writer without rights does not matter here.
        let _ = nfs.close(caller, *object, owner).await;
    }
    assert!(smb.flush(&scope, handle).await.is_err(), "the flush saves");
    assert!(smb.close(&scope, handle).await.is_err(), "the close saves");
    Ok(())
}

#[tokio::test]
async fn saved_checkpoint_removed() -> TestResult<()> {
    let mounts = Mounts::start(false, None).await?;
    let result = saved_steps(&mounts).await;
    mounts.shutdown().await;
    result
}

/// A stable NFS write leaves a checkpoint of the open file. The version that the close publishes
/// replaces it, so its room is free for the next file.
async fn saved_steps(mounts: &Mounts) -> TestResult<()> {
    let stage_dir = mounts.seed.vfs_stage.clone().ok_or("no stage folder")?;
    mounts.put("shared.txt", b"first version").await?;
    let (_, mount) = mounts.bind_host(&HostKey::generate()?).await?;
    let context = mounts.seed.context.clone();
    let writer = nfs_writer(mounts, context, &mount, Some(b"saved")).await?;
    let (nfs, caller, object, owner) = writer;
    assert_eq!(checkpoints(&stage_dir)?.len(), 1, "the write is stable");
    assert_eq!(nfs.close(&caller, object, &owner).await, Ok(()));
    assert_eq!(mounts.get("shared.txt").await?, b"saved version");
    assert!(checkpoints(&stage_dir)?.is_empty(), "its room is not free");
    Ok(())
}

/// The NFS backend, its caller and the open `shared.txt` of a writer, which saves `data`.
pub(super) async fn nfs_writer(
    mounts: &Mounts,
    context: Arc<DriverContext>,
    mount: &MountView,
    data: Option<&'static [u8]>,
) -> TestResult<(ArunaNfsBackend, Caller, ObjectRef, OwnerKey)> {
    let (nfs, caller) = mounts.nfs_caller(context, mount).await?;
    let failed = |status: NfsStat4| format!("the NFS call failed: {status:?}");
    let root = ObjectRef {
        mount_id: caller.export.mount_id,
        object_id: caller.export.root,
    };
    let found = nfs.lookup(&caller, root, "shared.txt").await;
    let object = found.map_err(failed)?;
    let owner = OwnerKey {
        client_id: 1,
        owner: b"writer"[..].into(),
    };
    let request = ShareRequest {
        owner: owner.clone(),
        access: share::BOTH,
        deny: 0,
    };
    let opened = nfs.open(&caller, object, &request).await;
    opened.map_err(failed)?;
    let state = IoState::Open {
        owner: owner.clone(),
        lock_owner: None,
    };
    if let Some(data) = data {
        let saved = nfs.write(&caller, object, &state, 0, data.into(), StableHow::FileSync);
        saved.await.map_err(failed)?;
    }
    Ok((nfs, caller, object, owner))
}

/// The NFS backend, its caller and the open new file `name` of a writer, which wrote `data`.
pub(super) async fn nfs_creator(
    mounts: &Mounts,
    mount: &MountView,
    (name, data): (&str, &'static [u8]),
) -> TestResult<(ArunaNfsBackend, Caller, ObjectRef, OwnerKey)> {
    let context = mounts.seed.context.clone();
    let (nfs, caller) = mounts.nfs_caller(context, mount).await?;
    let failed = |status: NfsStat4| format!("the NFS call failed: {status:?}");
    let root = ObjectRef {
        mount_id: caller.export.mount_id,
        object_id: caller.export.root,
    };
    let owner = OwnerKey {
        client_id: 1,
        owner: b"writer"[..].into(),
    };
    let request = ShareRequest {
        owner: owner.clone(),
        access: share::BOTH,
        deny: 0,
    };
    let (mode, change) = (CreateMode::Guarded, AttributeChange::default());
    let created = nfs.create_file(&caller, root, name, mode, &request, &change);
    let object = created.await.map_err(failed)?.object;
    let opened = nfs.open(&caller, object, &request).await;
    opened.map_err(failed)?;
    let state = IoState::Open {
        owner: owner.clone(),
        lock_owner: None,
    };
    let saved = nfs.write(&caller, object, &state, 0, data.into(), StableHow::Unstable);
    saved.await.map_err(failed)?;
    Ok((nfs, caller, object, owner))
}

/// The SMB backend and share scope of a user with a credential of its own, and that credential.
async fn other_user(
    mounts: &Mounts,
    context: Arc<DriverContext>,
) -> TestResult<(ArunaSmbBackend, Scope, S3Credentials)> {
    let (route, token) = (&mounts.seed.base_url, &mounts.token);
    let (smb, mut scope) = mounts.smb_caller(context).await?;
    let keys = create_s3_credentials(route, token, &mounts.group_id).await?;
    scope.credential.access_key = keys.access_key_id.clone();
    let grant = smb.connect_tree(&scope.credential, &scope.share).await?;
    scope.incarnation = grant.incarnation;
    Ok((smb, scope, keys))
}

/// An SMB user saves into a file that an NFS writer holds open, with `data` of its own or none.
/// When the `host` of the writer, its access `key` or both are revoked, the bucket keeps what the
/// user saved, and the writer reads and publishes nothing more.
async fn revoked_writer_steps(
    mounts: &Mounts,
    data: Option<&'static [u8]>,
    (host, key): (bool, bool),
) -> TestResult<()> {
    let stage_dir = mounts.seed.vfs_stage.clone().ok_or("no stage folder")?;
    mounts.put("shared.txt", b"first version").await?;
    let (enrolled, mount) = mounts.bind_host(&HostKey::generate()?).await?;
    let context = mounts.seed.context.clone();
    let (nfs, caller, object, owner) = nfs_writer(mounts, context.clone(), &mount, data).await?;
    let (smb, scope, keys) = other_user(mounts, context).await?;
    let handle = smb_edit(&smb, &scope, "shared.txt", (6, b"EDIT")).await?;
    smb.close(&scope, handle).await?;

    if key {
        mounts.revoke_key().await?;
        let state = IoState::Open {
            owner: owner.clone(),
            lock_owner: None,
        };
        let read = nfs.read(&caller, object, &state, 0, 64).await;
        assert!(read.is_err(), "the revoked writer reads nothing");
        let saved = nfs.commit(&caller, object, 0, 0).await;
        assert!(saved.is_err(), "the revoked writer saves nothing");
    }
    if host {
        mounts.revoke_host(&enrolled.host_id).await?;
    }
    assert_eq!(nfs.close(&caller, object, &owner).await, Ok(()));
    let mut edited = b"first EDITion".to_vec();
    edited[..5].copy_from_slice(data.unwrap_or(b"first"));
    let s3 = s3_client(mounts.seed.s3.as_ref().ok_or("the seed runs no S3")?, &keys);
    let object = s3.get_object().bucket(BUCKET).key("shared.txt").send();
    let current = object.await?.body.collect().await?.into_bytes();
    assert_eq!(current, edited, "what the bucket holds");
    assert!(kept_for(mounts, &keys).await?.is_empty());
    assert!(checkpoints(&stage_dir)?.is_empty());
    Ok(())
}

#[tokio::test]
async fn queued_checkpoint_stays() -> TestResult<()> {
    let mounts = Mounts::start(false, None).await?;
    let result = queued_steps(&mounts, Some(b"saved"), false).await;
    mounts.shutdown().await;
    result
}

#[tokio::test]
async fn refused_delete_stays() -> TestResult<()> {
    let mounts = Mounts::start(false, None).await?;
    let result = queued_steps(&mounts, Some(b"saved"), true).await;
    mounts.shutdown().await;
    result
}

#[tokio::test]
async fn first_checkpoint_apart() -> TestResult<()> {
    let mounts = Mounts::start(false, None).await?;
    let result = queued_steps(&mounts, None, false).await;
    mounts.shutdown().await;
    result
}

/// An SMB user deletes a file that an NFS writer holds open, so the SMB close stays queued with
/// the bytes of the file. The next COMMITs of the writer leave them in a stage of their own, also
/// when the writer saved no `data` before, or when the delete was `refused` after a restart.
async fn queued_steps(
    mounts: &Mounts,
    data: Option<&'static [u8]>,
    refused: bool,
) -> TestResult<()> {
    let stage_dir = mounts.seed.vfs_stage.clone().ok_or("no stage folder")?;
    let (route, token) = (&mounts.seed.base_url, &mounts.token);
    mounts.put("shared.txt", b"first version").await?;
    let (_, mount) = mounts.bind_host(&HostKey::generate()?).await?;
    let context = mounts.seed.context.clone();
    let mut writer = nfs_writer(mounts, context.clone(), &mount, data).await?;
    let (smb, scope, keys) = other_user(mounts, context).await?;
    let edit: &[u8] = if data.is_some() { b"" } else { b"EDIT!" };
    let handle = smb_edit(&smb, &scope, "shared.txt", (0, edit)).await?;
    smb.set_disposition(&scope, handle, true).await?;
    smb.close(&scope, handle).await?;
    if refused {
        revoke_s3_credentials(route, token, &keys.access_key_id).await?;
        let (context, report) = cold_start(mounts, &stage_dir).await?;
        assert!(report.corrupt.is_empty(), "{report:?}");
        wait_until("recovery keeps the queued bytes", WAIT_CAP, || async {
            let kept = kept_stages(mounts).await;
            kept.is_ok_and(|kept| kept == ["shared.txt: lost_life"])
        })
        .await?;
        writer = nfs_writer(mounts, Arc::new(context), &mount, Some(b"again")).await?;
    }
    let (nfs, caller, object, _) = writer;
    let committed = nfs.commit(&caller, object, 0, 0).await;
    committed.map_err(|status| format!("the NFS call failed: {status:?}"))?;
    let stages = checkpoints(&stage_dir)?.into_iter();
    let stages: BTreeSet<_> = stages.map(|(_, stage_id)| stage_id).collect();
    assert_eq!(stages.len(), 2, "the queued copy shares its stage");
    // The node refuses to start while a checkpoint that a row names is missing.
    let (_, report) = cold_start(mounts, &stage_dir).await?;
    assert!(report.corrupt.is_empty(), "{report:?}");
    Ok(())
}

#[tokio::test]
async fn final_delete_starts() -> TestResult<()> {
    let mounts = Mounts::start(false, None).await?;
    let result = final_delete_steps(&mounts).await;
    mounts.shutdown().await;
    result
}

/// Two SMB users hold a file open. One edits and deletes it, so that close stays queued with the
/// bytes; the close of the other deletes file and bytes. The node still starts after that.
async fn final_delete_steps(mounts: &Mounts) -> TestResult<()> {
    let stage_dir = mounts.seed.vfs_stage.clone().ok_or("no stage folder")?;
    mounts.put("shared.txt", b"first version").await?;
    let (smb, scope) = mounts.smb_caller(mounts.seed.context.clone()).await?;
    let other = smb_edit(&smb, &scope, "shared.txt", (0, b"")).await?;
    let handle = smb_edit(&smb, &scope, "shared.txt", (0, b"EDIT!")).await?;
    smb.set_disposition(&scope, handle, true).await?;
    smb.close(&scope, handle).await?;
    assert_eq!(checkpoints(&stage_dir)?.len(), 1, "the close is queued");
    smb.close(&scope, other).await?;
    assert_eq!(checkpoints(&stage_dir)?.len(), 0, "the file is deleted");
    let (_, report) = cold_start(mounts, &stage_dir).await?;
    assert!(report.corrupt.is_empty(), "{report:?}");
    Ok(())
}

#[tokio::test]
async fn saved_delete_survives() -> TestResult<()> {
    for retried in [false, true] {
        let mounts = Mounts::start(false, None).await?;
        let result = saved_delete_steps(&mounts, retried).await;
        mounts.shutdown().await;
        result.map_err(|error| format!("retried {retried}: {error}"))?;
    }
    Ok(())
}

/// An SMB user deletes a new file that an NFS program still writes. The program saves it and goes
/// on reading, and the node restarts, also after it `retried` the waiting delete: the file goes.
async fn saved_delete_steps(mounts: &Mounts, retried: bool) -> TestResult<()> {
    let stage_dir = mounts.seed.vfs_stage.clone().ok_or("no stage folder")?;
    let (_, mount) = mounts.bind_host(&HostKey::generate()?).await?;
    let draft = ("draft.txt", &b"draft"[..]);
    let (nfs, caller, object, owner) = nfs_creator(mounts, &mount, draft).await?;
    let (smb, scope) = mounts.smb_caller(mounts.seed.context.clone()).await?;
    let request = OpenRequest {
        path: "draft.txt".to_string(),
        disposition: Disposition::Open,
        kind: Some(ObjectKind::File),
        granted: DELETE | READ_ATTRIBUTES,
        share_access: 7,
        delete_on_close: true,
    };
    let doomed = smb.open(&scope, request).await?.handle;
    smb.close(&scope, doomed).await?;
    let reading = ShareRequest {
        owner,
        access: share::READ,
        deny: 0,
    };
    let saved = nfs.open(&caller, object, &reading).await;
    saved.map_err(|status| format!("the NFS call failed: {status:?}"))?;
    assert_eq!(mounts.get("draft.txt").await?, b"draft");

    let bucket = drive(BucketScopeOperation::new(BUCKET), &mounts.seed.context).await?;
    let serving = (mounts.seed.net.node_id(), mounts.seed.realm_id);
    let drain = |context: &DriverContext| {
        let (now_ms, routing) = (aruna_clock::unix_timestamp_millis(), node_routing(context));
        DrainClosesOperation::for_scope(bucket.clone(), now_ms, serving, routing)
    };
    if retried {
        drive(drain(&mounts.seed.context), &mounts.seed.context).await?;
    }
    let (context, _) = cold_start(mounts, &stage_dir).await?;
    wait_until("the waiting delete ends", WAIT_CAP, || async {
        let ended = drive(drain(&context), &context).await;
        ended.is_ok_and(|ended| ended.next_after.is_none())
    })
    .await?;
    assert!(
        mounts.missing("draft.txt").await,
        "the deleted file is back"
    );
    Ok(())
}
