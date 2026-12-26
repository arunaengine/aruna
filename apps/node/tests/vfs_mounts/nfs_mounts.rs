//! NFSv4.1 mounts end to end: REST host enrollment and bindings, loopback cleartext writes,
//! renames and removal checked through S3, and RFC 9289 mutual TLS ended by host revocation.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::sync::Arc;

use aruna_admission::RateLimits;
use aruna_nfs::types::share;
use aruna_nfs::{AttributeChange, CreateMode, IoState, NfsBackend, NfsStat4, ObjectRef};
use aruna_nfs::{OwnerKey, ShareRequest, StableHow};
use bytes::Bytes;
use tokio_util::sync::CancellationToken;

use super::nfs_client::{self, CREATOR, NfsClient, UNSTABLE};
use super::slow_mounts::set_group_quota;
use super::{HostKey, Mounts, drop_publishing, loopback_tls, server_tls, start_nfs};
use crate::shared::{TestResult, WAIT_CAP, wait_until};

#[tokio::test]
async fn nfs_loopback_lifecycle() -> TestResult<()> {
    let mounts = Mounts::start(false, Some(loopback_tls())).await?;
    let result = lifecycle_steps(&mounts).await;
    mounts.shutdown().await;
    result
}

async fn lifecycle_steps(mounts: &Mounts) -> TestResult<()> {
    let address = mounts.nfs.ok_or("no NFS listener")?;
    let (_, mount) = mounts.bind_host(&HostKey::generate()?).await?;
    let mut client = nfs_client::plain(address).await?;
    let root = client.export_root(&mount.mount_id).await?;
    mounts.put("implicit/file", b"x").await?;
    assert!(client.mkdir(&root, "implicit").await.is_err());
    assert!(mounts.missing("implicit/").await);
    let sub = client.mkdir(&root, "sub").await?;
    let hello = b"hello over NFSv4.1".to_vec();
    let (stateid, file) = client.open(&sub, "hello.txt", CREATOR).await?;
    client.write(&file, &stateid, &hello, UNSTABLE).await?;
    client.commit(&file).await?;
    client.close(&file, &stateid).await?;
    assert_eq!(
        mounts.get("sub/hello.txt").await?,
        hello,
        "the last close published"
    );
    assert_eq!(client.read_file(&sub, "hello.txt").await?, hello);

    let dest = client.mkdir(&root, "dest").await?;
    let (from, to) = (
        (sub.as_slice(), "hello.txt"),
        (dest.as_slice(), "hello.txt"),
    );
    client.rename(from, to).await?;
    assert_eq!(
        mounts.get("dest/hello.txt").await?,
        hello,
        "the move keeps the bytes"
    );
    assert!(
        mounts.missing("sub/hello.txt").await,
        "the old name is gone"
    );
    assert_eq!(client.read_file(&dest, "hello.txt").await?, hello);

    // A new file is stored also when nothing was written to it.
    let (stateid, file) = client.open(&root, "empty.txt", CREATOR).await?;
    client.close(&file, &stateid).await?;
    assert!(mounts.exists("empty.txt").await, "the new file is stored");

    // An unpublished file renamed over a committed name replaces it atomically.
    mounts.put("live.txt", b"live bytes").await?;
    let draft = b"the draft replaces the live object".to_vec();
    let (stateid, file) = client.open(&root, "draft.txt", CREATOR).await?;
    client.write(&file, &stateid, &draft, UNSTABLE).await?;
    client.commit(&file).await?;
    let (from, to) = (
        (root.as_slice(), "draft.txt"),
        (root.as_slice(), "live.txt"),
    );
    client.rename(from, to).await?;
    client.close(&file, &stateid).await?;
    assert_eq!(mounts.get("live.txt").await?, draft);
    assert!(mounts.missing("draft.txt").await, "the draft name is gone");
    assert_eq!(client.read_file(&root, "live.txt").await?, draft);

    client.remove(&dest, "hello.txt").await?;
    assert!(
        mounts.missing("dest/hello.txt").await,
        "REMOVE deleted the object"
    );
    Ok(())
}

#[tokio::test]
async fn nfs_dropped_close() -> TestResult<()> {
    let mounts = Mounts::start(false, None).await?;
    let result = dropped_steps(&mounts).await;
    mounts.shutdown().await;
    result
}

/// A CLOSE whose connection ends while it publishes still ends its publication, so the next
/// open and save of the file never wait for it without end.
async fn dropped_steps(mounts: &Mounts) -> TestResult<()> {
    let (_, mount) = mounts.bind_host(&HostKey::generate()?).await?;
    let context = mounts.seed.context.clone();
    let (backend, caller) = mounts.nfs_caller(context.clone(), &mount).await?;
    let root = ObjectRef {
        mount_id: caller.export.mount_id,
        object_id: caller.export.root,
    };
    let owner = OwnerKey {
        client_id: 1,
        owner: Bytes::from_static(b"writer"),
    };
    let request = ShareRequest {
        owner: owner.clone(),
        access: share::BOTH,
        deny: 0,
    };
    let state = IoState::Open {
        owner: owner.clone(),
        lock_owner: None,
    };
    let failed = |status: NfsStat4| format!("the NFS call failed: {status:?}");
    let change = AttributeChange::default();
    let created = backend
        .create_file(
            &caller,
            root,
            "saved.txt",
            CreateMode::Guarded,
            &request,
            &change,
        )
        .await;
    let file = created.map_err(failed)?.object;
    for (index, data) in [&b"first"[..], b"later"].into_iter().enumerate() {
        let open = backend.open(&caller, file, &request);
        let opened = tokio::time::timeout(WAIT_CAP, open).await?;
        opened.map_err(failed)?;
        let data = Bytes::from_static(data);
        let write = backend.write(&caller, file, &state, 0, data.clone(), StableHow::Unstable);
        write.await.map_err(failed)?;
        let close = backend.close(&caller, file, &owner);
        if index == 0 {
            drop_publishing(&context, close).await?;
            // The engine asks for the release of the open again until it has ended.
            let release = || async { backend.release_open(&caller, file, &owner).await.is_ok() };
            wait_until("the dropped close ends", WAIT_CAP, release).await?;
        } else {
            let closed = tokio::time::timeout(WAIT_CAP, close).await?;
            closed.map_err(failed)?;
        }
        assert_eq!(mounts.get("saved.txt").await?, data);
    }
    Ok(())
}

#[tokio::test]
async fn nfs_mtls_revocation() -> TestResult<()> {
    let (tls, authority) = server_tls()?;
    let mounts = Mounts::start(false, Some(tls)).await?;
    let result = revocation_steps(&mounts, &authority).await;
    mounts.shutdown().await;
    result
}

async fn revocation_steps(
    mounts: &Mounts,
    authority: &rustls::pki_types::CertificateDer<'static>,
) -> TestResult<()> {
    let address = mounts.nfs.ok_or("no NFS listener")?;
    let host = HostKey::generate()?;
    let (enrolled, mount) = mounts.bind_host(&host).await?;
    let report = b"report read over RPC-over-TLS".to_vec();
    mounts.put("report.txt", &report).await?;
    let stream = nfs_client::secure(address, authority, &host).await?;
    let (_, connection) = stream.get_ref();
    assert_eq!(
        connection.alpn_protocol(),
        Some(aruna_nfs::tls::SUNRPC_ALPN)
    );
    let mut client = NfsClient::start(stream).await?;
    let root = client.export_root(&mount.mount_id).await?;
    assert_eq!(client.read_file(&root, "report.txt").await?, report);

    mounts.revoke_host(&enrolled.host_id).await?;
    assert!(
        client.closed().await,
        "host revocation closes the live mTLS connection"
    );
    // The revoked key may finish TLS, but the server closes before any RPC is answered.
    let refused = match nfs_client::secure(address, authority, &host).await {
        Ok(stream) => NfsClient::start(stream).await.is_err(),
        Err(_) => true,
    };
    assert!(refused, "a revoked host key opens no NFS session");
    Ok(())
}

// A retried exclusive create reopens its own file on a fresh server over the same storage, as
// after a restart, while a file deleted and created again under the name refuses the retry.
#[tokio::test]
async fn nfs_exclusive_restart() -> TestResult<()> {
    let mounts = Mounts::start(false, Some(loopback_tls())).await?;
    let result = exclusive_steps(&mounts).await;
    mounts.shutdown().await;
    result
}

async fn exclusive_steps(mounts: &Mounts) -> TestResult<()> {
    let address = mounts.nfs.ok_or("no NFS listener")?;
    let (_, mount) = mounts.bind_host(&HostKey::generate()?).await?;
    let mut client = nfs_client::plain(address).await?;
    let root = client.export_root(&mount.mount_id).await?;
    let (stateid, kept) = client.create_exclusive(&root, "kept.bin", [1; 8]).await?;
    client.close(&kept, &stateid).await?;
    let (stateid, gone) = client.create_exclusive(&root, "gone.bin", [2; 8]).await?;
    client.close(&gone, &stateid).await?;
    client.remove(&root, "gone.bin").await?;
    let (stateid, replacement) = client.open(&root, "gone.bin", CREATOR).await?;
    client.close(&replacement, &stateid).await?;
    // The fresh backend shares only the node's storage, none of the first one's memory.
    let stop = CancellationToken::new();
    let limits = Arc::new(RateLimits::default());
    let (_, fresh, handle) = start_nfs(&mounts.seed, loopback_tls(), limits, &stop).await?;
    let result = async {
        let mut client = nfs_client::plain(fresh).await?;
        let root = client.export_root(&mount.mount_id).await?;
        let (stateid, replayed) = client.create_exclusive(&root, "kept.bin", [1; 8]).await?;
        assert_eq!(replayed, kept, "the retry reopens the file it created");
        client.close(&replayed, &stateid).await?;
        let refused = client.create_exclusive(&root, "gone.bin", [2; 8]).await;
        let error = refused.err().ok_or("the replacement refuses the retry")?;
        assert!(error.to_string().contains("status 17"), "{error}");
        TestResult::<()>::Ok(())
    }
    .await;
    stop.cancel();
    handle.abort();
    handle.wait().await;
    result
}

// A retried exclusive create reopens its own file, still open or closed. Once that file is
// removed or renamed, nothing of the create is left and the name is free for a new file.
#[tokio::test]
async fn nfs_exclusive_again() -> TestResult<()> {
    let mounts = Mounts::start(false, Some(loopback_tls())).await?;
    let result = repeated_steps(&mounts).await;
    mounts.shutdown().await;
    result
}

async fn repeated_steps(mounts: &Mounts) -> TestResult<()> {
    let address = mounts.nfs.ok_or("no NFS listener")?;
    let (_, mount) = mounts.bind_host(&HostKey::generate()?).await?;
    let mut client = nfs_client::plain(address).await?;
    let root = client.export_root(&mount.mount_id).await?;
    let (first, file) = client.create_exclusive(&root, "a.tmp", [1; 8]).await?;
    let (second, replayed) = client.create_exclusive(&root, "a.tmp", [1; 8]).await?;
    assert_eq!(replayed, file, "the retry reopens the open file");
    client.close(&file, &first).await?;
    client.close(&file, &second).await?;
    let (stateid, replayed) = client.create_exclusive(&root, "a.tmp", [1; 8]).await?;
    assert_eq!(replayed, file, "the retry reopens the closed file");
    client.close(&file, &stateid).await?;
    let other = client.create_exclusive(&root, "a.tmp", [2; 8]).await;
    let error = other.err().ok_or("another create refuses the taken name")?;
    assert!(error.to_string().contains("status 17"), "{error}");

    client.remove(&root, "a.tmp").await?;
    let (stateid, again) = client.create_exclusive(&root, "a.tmp", [1; 8]).await?;
    assert_ne!(again, file, "the name of a removed file takes a new one");
    client.close(&again, &stateid).await?;
    client.rename((&root, "a.tmp"), (&root, "b.tmp")).await?;
    let (stateid, third) = client.create_exclusive(&root, "a.tmp", [1; 8]).await?;
    assert_ne!(third, again, "the name of a renamed file takes a new one");
    client.close(&third, &stateid).await?;
    Ok(())
}

// A folder uploaded over S3 has no marker, so its open handle rests on its first file. The
// handle and those of the folders above it keep working after that file is removed or renamed.
#[tokio::test]
async fn nfs_empties_uploaded() -> TestResult<()> {
    let mounts = Mounts::start(false, Some(loopback_tls())).await?;
    let result = emptied_steps(&mounts).await;
    mounts.shutdown().await;
    result
}

async fn emptied_steps(mounts: &Mounts) -> TestResult<()> {
    let address = mounts.nfs.ok_or("no NFS listener")?;
    let (_, mount) = mounts.bind_host(&HostKey::generate()?).await?;
    for key in ["d/a", "d/b", "p/q/a", "p/q/b", "p/q/c"] {
        mounts.put(key, b"uploaded").await?;
    }
    let mut client = nfs_client::plain(address).await?;
    let root = client.export_root(&mount.mount_id).await?;
    let folder = client.lookup(&root, "d").await?;
    client.remove(&folder, "a").await?;
    client.remove(&folder, "b").await?;
    client.remove(&root, "d").await?;
    let upper = client.lookup(&root, "p").await?;
    let lower = client.lookup(&upper, "q").await?;
    for name in ["a", "b", "c"] {
        client.remove(&lower, name).await?;
    }
    client.remove(&upper, "q").await?;
    client.remove(&root, "p").await?;
    assert_eq!(client.listed(&root).await?, Vec::new());
    Ok(())
}

#[tokio::test]
async fn nfs_renames_uploaded() -> TestResult<()> {
    let mounts = Mounts::start(false, Some(loopback_tls())).await?;
    let result = renamed_steps(&mounts).await;
    mounts.shutdown().await;
    result
}

async fn renamed_steps(mounts: &Mounts) -> TestResult<()> {
    let address = mounts.nfs.ok_or("no NFS listener")?;
    let (_, mount) = mounts.bind_host(&HostKey::generate()?).await?;
    for key in ["d/a", "d/b", "p/q/a", "p/q/b", "p/q/c"] {
        mounts.put(key, b"uploaded").await?;
    }
    let mut client = nfs_client::plain(address).await?;
    let root = client.export_root(&mount.mount_id).await?;
    // The move inside the folder leaves it its new name, the moves out of it a marker.
    let folder = client.lookup(&root, "d").await?;
    client.rename((&folder, "a"), (&folder, "z")).await?;
    // A lookup finds another file first now, and after the upload once more another one.
    client.lookup(&root, "d").await?;
    mounts.put("d/0", b"uploaded").await?;
    client.lookup(&root, "d").await?;
    client.remove(&folder, "0").await?;
    client.rename((&folder, "z"), (&root, "z")).await?;
    client.rename((&folder, "b"), (&root, "b")).await?;
    assert_eq!(client.listed(&folder).await?, Vec::new());
    // A removal left a marker, and the file the handle rests on is still there. The marker is no
    // entry of the folder, neither before nor after the next lookup.
    mounts.put("m/b", b"uploaded").await?;
    client.lookup(&root, "m").await?;
    mounts.put("m/a", b"uploaded").await?;
    let marked = client.lookup(&root, "m").await?;
    client.remove(&marked, "b").await?;
    client.modified(&marked).await?;
    client.lookup(&root, "m").await?;
    client.modified(&marked).await?;
    // The marker a removal wrote is live when the file the handles rest on moves out.
    let upper = client.lookup(&root, "p").await?;
    let lower = client.lookup(&upper, "q").await?;
    client.remove(&lower, "c").await?;
    client.rename((&lower, "a"), (&upper, "a")).await?;
    client.rename((&lower, "b"), (&upper, "b")).await?;
    client.remove(&upper, "q").await?;
    let names = client.listed(&upper).await?.into_iter();
    assert_eq!(names.map(|(name, _)| name).collect::<Vec<_>>(), ["a", "b"]);
    Ok(())
}

// An overwritten file shows the time of its current version, alone and in its folder.
#[tokio::test]
async fn nfs_overwrite_time() -> TestResult<()> {
    let mounts = Mounts::start(false, Some(loopback_tls())).await?;
    let result = overwrite_steps(&mounts).await;
    mounts.shutdown().await;
    result
}

async fn overwrite_steps(mounts: &Mounts) -> TestResult<()> {
    let address = mounts.nfs.ok_or("no NFS listener")?;
    let (_, mount) = mounts.bind_host(&HostKey::generate()?).await?;
    let mut client = nfs_client::plain(address).await?;
    let root = client.export_root(&mount.mount_id).await?;
    mounts.put("x.txt", b"first").await?;
    let file = client.lookup(&root, "x.txt").await?;
    let created = client.modified(&file).await?;
    let mut changed = created;
    while changed <= created {
        mounts.put("x.txt", b"other").await?;
        changed = mounts.version_time("x.txt").await?;
    }
    assert_eq!(client.modified(&file).await?, changed);
    let listed = client.listed(&root).await?;
    assert_eq!(listed, [("x.txt".to_string(), changed)]);
    // A write over NFS publishes a version of its own.
    let (stateid, file) = client.open(&root, "x.txt", CREATOR).await?;
    client.write(&file, &stateid, b"third", UNSTABLE).await?;
    client.close(&file, &stateid).await?;
    let published = mounts.version_time("x.txt").await?;
    assert_eq!(client.modified(&file).await?, published);
    Ok(())
}

#[tokio::test]
async fn nfs_downgrade_refusal() -> TestResult<()> {
    let mounts = Mounts::start(false, None).await?;
    let result = downgrade_steps(&mounts).await;
    mounts.shutdown().await;
    result
}

/// Downgrading a dirty NFS open propagates quota and permission refusals without losing bytes,
/// and a refused upgrade keeps the existing open and its deny bits intact.
async fn downgrade_steps(mounts: &Mounts) -> TestResult<()> {
    let (_, mount) = mounts.bind_host(&HostKey::generate()?).await?;
    let (backend, caller) = mounts
        .nfs_caller(mounts.seed.context.clone(), &mount)
        .await?;
    let root = ObjectRef {
        mount_id: caller.export.mount_id,
        object_id: caller.export.root,
    };
    let failed = |status: NfsStat4| format!("the NFS call failed: {status:?}");
    let owner_of = |name: &'static [u8]| OwnerKey {
        client_id: 1,
        owner: Bytes::from_static(name),
    };
    let share_of = |owner: &OwnerKey, access, deny| ShareRequest {
        owner: owner.clone(),
        access,
        deny,
    };
    let owner = owner_of(b"writer");
    let both = share_of(&owner, share::BOTH, 0);
    let read_only = share_of(&owner, share::READ, 0);
    let state = IoState::Open {
        owner: owner.clone(),
        lock_owner: None,
    };
    let change = AttributeChange::default();

    // Downgrade under full quota refuses with QuotaExceeded and keeps dirty bytes for retry.
    let created = backend
        .create_file(
            &caller,
            root,
            "quota.txt",
            CreateMode::Guarded,
            &both,
            &change,
        )
        .await;
    let quota_file = created.map_err(failed)?.object;
    backend
        .open(&caller, quota_file, &both)
        .await
        .map_err(failed)?;
    let write = backend.write(
        &caller,
        quota_file,
        &state,
        0,
        Bytes::from_static(b"saved"),
        StableHow::Unstable,
    );
    write.await.map_err(failed)?;
    set_group_quota(mounts, Some(1)).await?;
    assert_eq!(
        backend.open(&caller, quota_file, &read_only).await,
        Err(NfsStat4::QuotaExceeded)
    );
    assert!(mounts.missing("quota.txt").await);
    set_group_quota(mounts, None).await?;
    backend
        .open(&caller, quota_file, &read_only)
        .await
        .map_err(failed)?;
    assert_eq!(mounts.get("quota.txt").await?, b"saved");
    backend
        .close(&caller, quota_file, &owner)
        .await
        .map_err(failed)?;

    // A refused upgrade keeps the open and its deny bits; an allowed upgrade succeeds in place.
    mounts.put("share.txt", b"original").await?;
    let shared = backend
        .lookup(&caller, root, "share.txt")
        .await
        .map_err(failed)?;
    let other = owner_of(b"other");
    let third = owner_of(b"third");
    let deny_write = share_of(&owner, share::READ, share::WRITE);
    backend
        .open(
            &caller,
            shared,
            &share_of(&other, share::READ, share::WRITE),
        )
        .await
        .map_err(failed)?;
    backend
        .open(&caller, shared, &deny_write)
        .await
        .map_err(failed)?;
    let upgrade = share_of(&owner, share::BOTH, share::WRITE);
    assert_eq!(
        backend.open(&caller, shared, &upgrade).await,
        Err(NfsStat4::ShareDenied)
    );
    backend
        .close(&caller, shared, &other)
        .await
        .map_err(failed)?;
    assert_eq!(
        backend
            .open(&caller, shared, &share_of(&third, share::WRITE, 0))
            .await,
        Err(NfsStat4::ShareDenied)
    );
    backend
        .open(&caller, shared, &upgrade)
        .await
        .map_err(failed)?;
    let write = backend.write(
        &caller,
        shared,
        &state,
        0,
        Bytes::from_static(b"updated!"),
        StableHow::Unstable,
    );
    write.await.map_err(failed)?;
    backend
        .open(&caller, shared, &read_only)
        .await
        .map_err(failed)?;
    assert_eq!(mounts.get("share.txt").await?, b"updated!");
    backend
        .close(&caller, shared, &owner)
        .await
        .map_err(failed)?;

    // Without the right to write, the downgrade and the following close are refused.
    let created = backend
        .create_file(
            &caller,
            root,
            "revoked.txt",
            CreateMode::Guarded,
            &both,
            &change,
        )
        .await;
    let revoked_file = created.map_err(failed)?.object;
    backend
        .open(&caller, revoked_file, &both)
        .await
        .map_err(failed)?;
    let write = backend.write(
        &caller,
        revoked_file,
        &state,
        0,
        Bytes::from_static(b"secret"),
        StableHow::Unstable,
    );
    write.await.map_err(failed)?;
    mounts.revoke_key().await?;
    assert_eq!(
        backend.open(&caller, revoked_file, &read_only).await,
        Err(NfsStat4::Access)
    );
    // The close keeps the bytes for recovery and says that the name did not get them.
    assert_eq!(
        backend.close(&caller, revoked_file, &owner).await,
        Err(NfsStat4::Io)
    );
    let second = mounts.second_client().await?;
    assert!(Mounts::missing_for(&second, "revoked.txt").await);
    Ok(())
}
