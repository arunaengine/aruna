//! SMB 3.1.1 mounts end to end: streamed writes published by FLUSH, renames and deletes (also
//! create-time delete-on-close) keeping implicit parents, locks, case collisions, key revocation.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::future::Future;

use aruna_smb::messages::{LOCK_EXCLUSIVE, LOCK_IMMEDIATE, LOCK_UNLOCK};
use aruna_smb::{Disposition, ObjectKind, OpenRequest, SmbBackend};
use aruna_smb::{WriteMode, WriteRequest, status};

use super::smb_client::{DELETE, DIRECTORY, FILE_CREATE, FILE_OPEN, FILE_OPEN_IF, NOT_DIRECTORY};
use super::smb_client::{READ_ATTRIBUTES, READ_DATA, SmbClient, WRITER};
use super::{BUCKET, Mounts, drop_publishing};
use crate::shared::{TestResult, WAIT_CAP, wait_until};

/// Past the 1 MiB publication chunk, so FLUSH streams the image in more than one chunk.
const ALPHA_BYTES: usize = (1 << 20) + 70_000;

fn pattern(length: usize) -> Vec<u8> {
    (0..length).map(|index| (index % 251) as u8).collect()
}

#[tokio::test]
async fn smb_roundtrip_rename() -> TestResult<()> {
    let mounts = Mounts::start(true, None).await?;
    let result = roundtrip_steps(&mounts).await;
    mounts.shutdown().await;
    result
}

async fn roundtrip_steps(mounts: &Mounts) -> TestResult<()> {
    let address = mounts.smb.ok_or("no SMB listener")?;
    // `dir` exists only through this object, which makes it an implicit directory.
    mounts.put("dir/keep.txt", b"keep").await?;
    let mut client = SmbClient::login(address, &mounts.keys, BUCKET).await?;
    let alpha = pattern(ALPHA_BYTES);
    let file = client
        .open("dir\\alpha.bin", WRITER, FILE_CREATE, NOT_DIRECTORY)
        .await?;
    client.write_all(file, &alpha).await?;
    client.flush(file).await?;
    assert!(
        client.read_all(file, alpha.len()).await? == alpha,
        "SMB reads its own bytes"
    );
    client.close(file).await?;
    assert!(
        mounts.get("dir/alpha.bin").await? == alpha,
        "FLUSH published to S3"
    );

    // A new file is stored also when nothing was written to it.
    let empty = client
        .open("empty.txt", WRITER, FILE_CREATE, NOT_DIRECTORY)
        .await?;
    client.close(empty).await?;
    assert!(mounts.exists("empty.txt").await, "the new file is stored");

    // An unpublished file renamed over a committed name replaces it atomically.
    mounts.put("target.bin", b"live target").await?;
    let staged = b"fresh staged bytes".to_vec();
    let file = client
        .open("staging.bin", WRITER, FILE_CREATE, NOT_DIRECTORY)
        .await?;
    client.write(file, 0, &staged).await?;
    client.rename(file, "target.bin", true).await?;
    client.close(file).await?;
    assert_eq!(mounts.get("target.bin").await?, staged);
    assert!(
        mounts.missing("staging.bin").await,
        "the staged name is gone"
    );

    // Moving the last child out of the implicit `dir` keeps `dir` as a marker.
    mounts.delete("dir/keep.txt").await?;
    let other = client
        .open("other", READ_ATTRIBUTES, FILE_CREATE, DIRECTORY)
        .await?;
    client.close(other).await?;
    let file = client
        .open("dir\\alpha.bin", WRITER, FILE_OPEN, NOT_DIRECTORY)
        .await?;
    client.rename(file, "other\\alpha.bin", false).await?;
    client.close(file).await?;
    assert!(
        mounts.get("other/alpha.bin").await? == alpha,
        "the move keeps the bytes"
    );
    assert!(
        mounts.missing("dir/alpha.bin").await,
        "the old name is gone"
    );
    assert!(
        mounts.exists("dir/").await,
        "the parent marker of `dir` was written"
    );
    let parent = client
        .open("dir", READ_ATTRIBUTES, FILE_OPEN, DIRECTORY)
        .await?;
    client.close(parent).await?;

    let access = DELETE | READ_ATTRIBUTES;
    let file = client
        .open("target.bin", access, FILE_OPEN, NOT_DIRECTORY)
        .await?;
    client.dispose(file).await?;
    client.close(file).await?;
    assert!(
        mounts.missing("target.bin").await,
        "the delete-on-close removed the object"
    );
    Ok(())
}

#[tokio::test]
async fn dropped_flush_settles() -> TestResult<()> {
    let mounts = Mounts::start(false, None).await?;
    let result = dropped_steps(&mounts, false).await;
    mounts.shutdown().await;
    result
}

#[tokio::test]
async fn dropped_close_settles() -> TestResult<()> {
    let mounts = Mounts::start(false, None).await?;
    let result = dropped_steps(&mounts, true).await;
    mounts.shutdown().await;
    result
}

/// A FLUSH or a CLOSE whose caller goes away while it publishes still ends its publication, so
/// the next save and open of the bucket never wait for it without end.
async fn dropped_steps(mounts: &Mounts, close: bool) -> TestResult<()> {
    let context = &mounts.seed.context;
    let (backend, scope) = mounts.smb_caller(context.clone()).await?;
    let request = |disposition| OpenRequest {
        path: "saved.txt".to_string(),
        disposition,
        kind: Some(ObjectKind::File),
        granted: WRITER,
        share_access: 0,
        delete_on_close: false,
    };
    let write = |data: &'static [u8]| WriteRequest {
        offset: Some(0),
        data: data.into(),
        mode: WriteMode::Overwrite,
        through: false,
    };
    let created = backend.open(&scope, request(Disposition::Create)).await?;
    let mut handle = created.handle;
    backend.write(&scope, handle, write(b"first")).await?;
    if close {
        drop_publishing(context, backend.close(&scope, handle)).await?;
        let open = backend.open(&scope, request(Disposition::Open));
        handle = tokio::time::timeout(WAIT_CAP, open).await??.handle;
    } else {
        drop_publishing(context, backend.flush(&scope, handle)).await?;
        tokio::time::timeout(WAIT_CAP, backend.flush(&scope, handle)).await??;
    }
    // The open does not wait for the bytes of the dropped close, so they may still be on the way.
    wait_until("the dropped save ends", WAIT_CAP, || async {
        let saved = mounts.get("saved.txt").await;
        saved.is_ok_and(|saved| saved == b"first")
    })
    .await?;
    backend.write(&scope, handle, write(b"later")).await?;
    tokio::time::timeout(WAIT_CAP, backend.close(&scope, handle)).await??;
    assert_eq!(mounts.get("saved.txt").await?, b"later");
    Ok(())
}

#[tokio::test]
async fn smb_ambiguous_spelling() -> TestResult<()> {
    let mounts = Mounts::start(true, None).await?;
    let result = spelling_steps(&mounts).await;
    mounts.shutdown().await;
    result
}

/// Two S3 keys that differ only in case leave a third SMB spelling nothing to open or create,
/// while each exact spelling still opens its own object.
async fn spelling_steps(mounts: &Mounts) -> TestResult<()> {
    let address = mounts.smb.ok_or("no SMB listener")?;
    mounts.put("Notes.txt", b"first").await?;
    mounts.put("NOTES.TXT", b"second").await?;
    let mut client = SmbClient::login(address, &mounts.keys, BUCKET).await?;
    let folded = client
        .create("notes.txt", WRITER, FILE_OPEN_IF, NOT_DIRECTORY)
        .await?;
    assert_eq!(
        folded.status(),
        status::NAME_COLLISION,
        "an ambiguous spelling collides"
    );
    let listed = mounts.s3.list_objects_v2().bucket(BUCKET).send().await?;
    let keys: Vec<&str> = (listed.contents().iter())
        .filter_map(|object| object.key())
        .collect();
    assert_eq!(keys, ["NOTES.TXT", "Notes.txt"], "no third key was created");
    for (name, data) in [("Notes.txt", &b"first"[..]), ("NOTES.TXT", &b"second"[..])] {
        let file = client
            .open(name, WRITER, FILE_OPEN_IF, NOT_DIRECTORY)
            .await?;
        assert_eq!(client.read_all(file, data.len()).await?, data);
        client.close(file).await?;
        assert_eq!(mounts.get(name).await?, data);
    }
    Ok(())
}

/// The CREATE option `FILE_DELETE_ON_CLOSE`, which removes the file at its last close.
const DELETE_ON_CLOSE: u32 = 0x0000_1000;

#[tokio::test]
async fn smb_delete_marker() -> TestResult<()> {
    let mounts = Mounts::start(true, None).await?;
    let result = marker_steps(&mounts, false).await;
    mounts.shutdown().await;
    result
}

#[tokio::test]
async fn close_delete_marker() -> TestResult<()> {
    let mounts = Mounts::start(true, None).await?;
    let result = marker_steps(&mounts, true).await;
    mounts.shutdown().await;
    result
}

/// Deletes the last child of an implicit directory by a SetInfo disposition, or `at_create` by
/// the CREATE option, and checks the directory stays as a marker.
async fn marker_steps(mounts: &Mounts, at_create: bool) -> TestResult<()> {
    let address = mounts.smb.ok_or("no SMB listener")?;
    // `implicit` exists only through this object, which makes it an implicit directory.
    mounts.put("implicit/only.txt", b"the last child").await?;
    let mut client = SmbClient::login(address, &mounts.keys, BUCKET).await?;
    let access = DELETE | READ_ATTRIBUTES;
    let options = match at_create {
        true => NOT_DIRECTORY | DELETE_ON_CLOSE,
        false => NOT_DIRECTORY,
    };
    let file = client
        .open("implicit\\only.txt", access, FILE_OPEN, options)
        .await?;
    if !at_create {
        client.dispose(file).await?;
    }
    client.close(file).await?;
    assert!(
        mounts.missing("implicit/only.txt").await,
        "the delete-on-close removed the object"
    );
    assert!(
        mounts.exists("implicit/").await,
        "the parent marker of `implicit` was written"
    );
    let parent = client
        .open("implicit", READ_ATTRIBUTES, FILE_OPEN, DIRECTORY)
        .await?;
    client.close(parent).await?;
    Ok(())
}

// The listing of an uploaded folder goes on after the file the folder rested on is deleted,
// renamed, moved away or replaced.
#[tokio::test]
async fn smb_listing_continues() -> TestResult<()> {
    let mounts = Mounts::start(true, None).await?;
    let result = listing_steps(&mounts).await;
    mounts.shutdown().await;
    result
}

async fn listing_steps(mounts: &Mounts) -> TestResult<()> {
    let address = mounts.smb.ok_or("no SMB listener")?;
    let mut client = SmbClient::login(address, &mounts.keys, BUCKET).await?;
    mounts.put("new", b"new").await?;
    for (folder, change) in [
        ("deleted", None),
        ("renamed", Some(("renamed\\a", "renamed\\z"))),
        ("left", Some(("left\\a", "moved"))),
        ("replaced", Some(("new", "replaced\\a"))),
    ] {
        for name in ["a", "b"] {
            mounts.put(&format!("{folder}/{name}"), b"uploaded").await?;
        }
        let listed = client.open(folder, READ_DATA, FILE_OPEN, DIRECTORY).await?;
        assert_eq!(client.next_name(listed).await?, "a");
        let (source, target) = change.unzip();
        let source = source.map_or(format!("{folder}\\a"), str::to_string);
        let file = client
            .open(&source, WRITER, FILE_OPEN, NOT_DIRECTORY)
            .await?;
        match target {
            Some(target) => client.rename(file, target, true).await?,
            None => client.dispose(file).await?,
        }
        client.close(file).await?;
        let next = client.next_name(listed).await;
        assert_eq!(next.map_err(|error| format!("{folder}: {error}"))?, "b");
        client.close(listed).await?;
    }
    Ok(())
}

/// The range both opens of `smb_lock_cancel` contend for.
const LOCKED: (u64, u64) = (0, 16);

#[tokio::test]
async fn smb_lock_cancel() -> TestResult<()> {
    let mounts = Mounts::start(true, None).await?;
    let result = lock_steps(&mounts).await;
    mounts.shutdown().await;
    result
}

/// The status a probe gets within the deadlock cap; a broken connection counts as closed.
async fn bounded(probe: impl Future<Output = TestResult<Option<u32>>>) -> TestResult<Option<u32>> {
    match tokio::time::timeout(WAIT_CAP, probe).await {
        Ok(answer) => Ok(answer.ok().flatten()),
        Err(_) => Err("the SMB session neither answered nor closed".into()),
    }
}

async fn lock_steps(mounts: &Mounts) -> TestResult<()> {
    let address = mounts.smb.ok_or("no SMB listener")?;
    mounts.put("locked.bin", &pattern(64)).await?;
    let mut holder = SmbClient::login(address, &mounts.keys, BUCKET).await?;
    let mut other = SmbClient::login(address, &mounts.keys, BUCKET).await?;
    let held = holder
        .open("locked.bin", WRITER, FILE_OPEN, NOT_DIRECTORY)
        .await?;
    let exclusive = LOCK_EXCLUSIVE | LOCK_IMMEDIATE;
    assert_eq!(holder.lock(held, LOCKED, exclusive).await?, status::SUCCESS);
    let file = other
        .open("locked.bin", WRITER, FILE_OPEN, NOT_DIRECTORY)
        .await?;
    let read = other.read_at(file, LOCKED.0, LOCKED.1 as u32).await?;
    assert_eq!(
        read.status(),
        status::LOCK_CONFLICT,
        "an exclusive lock refuses the READ of another open"
    );

    // The plaintext CANCEL is processed before the probe, and before the holder unlocks.
    let waiting = other.lock_start(file, LOCKED, LOCK_EXCLUSIVE).await?;
    other.cancel_plain(waiting).await?;
    let first = bounded(other.probe()).await?;
    if first == Some(status::CANCELLED) {
        assert_eq!(
            bounded(other.probe()).await?,
            None,
            "a plaintext CANCEL cancelled a LOCK of a session that serves on"
        );
    }
    assert_eq!(
        holder.lock(held, LOCKED, LOCK_UNLOCK).await?,
        status::SUCCESS
    );
    if first == Some(status::SUCCESS) {
        assert_eq!(
            other.answer().await?,
            Some(status::SUCCESS),
            "the waiting LOCK is granted once the holder unlocks"
        );
    }
    holder.close(held).await?;
    Ok(())
}

#[tokio::test]
async fn smb_key_revocation() -> TestResult<()> {
    let mounts = Mounts::start(true, None).await?;
    let result = revocation_steps(&mounts).await;
    mounts.shutdown().await;
    result
}

/// Whether the session answers as expired or deleted, or the connection is gone.
async fn session_ended(client: &mut SmbClient) -> bool {
    match client.probe().await {
        Ok(Some(answer)) => [
            status::NETWORK_SESSION_EXPIRED,
            status::USER_SESSION_DELETED,
        ]
        .contains(&answer),
        Ok(None) | Err(_) => true,
    }
}

async fn revocation_steps(mounts: &Mounts) -> TestResult<()> {
    let address = mounts.smb.ok_or("no SMB listener")?;
    let mut client = SmbClient::login(address, &mounts.keys, BUCKET).await?;
    assert_eq!(
        client.probe().await?,
        Some(status::SUCCESS),
        "the live session serves"
    );
    let file = client
        .open("held.bin", WRITER, FILE_CREATE, NOT_DIRECTORY)
        .await?;
    client.write(file, 0, b"held by the revoked key").await?;
    mounts.revoke_key().await?;
    let client = tokio::sync::Mutex::new(client);
    let shared = &client;
    wait_until(
        "the revoked SMB session ends",
        WAIT_CAP,
        move || async move { session_ended(&mut *shared.lock().await).await },
    )
    .await?;
    let mut fresh = SmbClient::connect(address).await?;
    fresh.negotiate().await?;
    let keys = &mounts.keys;
    let answer = fresh
        .setup(&keys.access_key_id, &keys.access_secret)
        .await?;
    assert_eq!(
        answer,
        status::LOGON_FAILURE,
        "a revoked key cannot log in again"
    );
    Ok(())
}

#[tokio::test]
async fn smb_tunnel_roundtrip() -> TestResult<()> {
    let mounts = Mounts::start(false, None).await?;
    let result = tunnel_steps(&mounts).await;
    mounts.shutdown().await;
    result
}

async fn tunnel_steps(mounts: &Mounts) -> TestResult<()> {
    let stop = tokio_util::sync::CancellationToken::new();
    let backend = std::sync::Arc::new(aruna_smb::ArunaSmbBackend::new(
        mounts.seed.context.clone(),
        aruna_smb::ArunaSmbConfig {
            realm_id: mounts.seed.realm_id,
            node_id: mounts.seed.net.node_id(),
            credential_key: mounts.seed.net.credential_encryption_key(),
        },
    ));
    let server = aruna_smb::SmbServer::new(
        backend,
        std::sync::Arc::new(aruna_admission::RateLimits::default()),
        aruna_smb::SmbConfig::default(),
    )?;
    let (smb_tunnel, mut smb_handle) = server.into_tunnel(stop.clone());
    assert!(!smb_handle.is_finished(), "tunnel-only handle stays alive");

    let state = std::sync::Arc::new(
        aruna_api::server::state::ServerState::new(
            mounts.seed.context.clone(),
            mounts.seed.realm_id,
            mounts.seed.net.node_id(),
            mounts.seed.capabilities.clone(),
            false,
            None,
            aruna_runner::jobs::runtime::JobsRuntime::new(),
        )
        .await
        .with_smb_tunnel(std::sync::Arc::new(
            aruna::startup::listeners::NodeSmbTunnel(smb_tunnel),
        )),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let rest_addr = listener.local_addr()?;
    state.register_rest_interface(rest_addr).await;
    let api_server = aruna_api::server::Server::new(
        state,
        aruna_api::server::ServerConfig {
            http_addr: rest_addr,
            max_body_size: aruna_core::listener::MAX_BODY_SIZE,
            cors: aruna_api::cors::CorsConfig::new(vec![]),
        },
    );
    let router = api_server.build_router();
    let rest_task = tokio::spawn(async move {
        let _ = axum::serve(
            listener,
            router.into_make_service_with_connect_info::<std::net::SocketAddr>(),
        )
        .await;
    });

    let api_origin = format!("http://{rest_addr}");
    let http = reqwest::Client::new();
    let unauth = http
        .head(format!("{api_origin}/api/v1/data/vfs/smb/tunnel"))
        .send()
        .await?;
    assert_eq!(unauth.status(), reqwest::StatusCode::UNAUTHORIZED);
    let ready = http
        .head(format!("{api_origin}/api/v1/data/vfs/smb/tunnel"))
        .bearer_auth(&mounts.token)
        .send()
        .await?;
    assert_eq!(ready.status(), reqwest::StatusCode::NO_CONTENT);

    let tunnel = aruna_cli::mount::tunnel::start_tunnel(aruna_cli::mount::tunnel::TunnelConfig {
        api_base: api_origin.clone(),
        bearer_token: mounts.token.clone(),
        bind_port: 0,
        read_only: false,
    })
    .await?;

    let mut client = SmbClient::login(tunnel.local_addr(), &mounts.keys, BUCKET).await?;
    let payload = pattern(ALPHA_BYTES);
    let file = client
        .open("tunneled.bin", WRITER, FILE_CREATE, NOT_DIRECTORY)
        .await?;
    client.write_all(file, &payload).await?;
    client.flush(file).await?;
    assert!(
        client.read_all(file, payload.len()).await? == payload,
        "tunneled SMB reads its own bytes"
    );
    client.close(file).await?;
    assert!(
        mounts.get("tunneled.bin").await? == payload,
        "tunneled SMB write published to S3"
    );

    let opened = client
        .open("tunneled.bin", WRITER, FILE_OPEN, NOT_DIRECTORY)
        .await?;
    client.rename(opened, "renamed.bin", true).await?;
    client.close(opened).await?;
    assert!(mounts.missing("tunneled.bin").await);
    assert!(mounts.get("renamed.bin").await? == payload);

    let doomed = client
        .open(
            "renamed.bin",
            DELETE | READ_ATTRIBUTES,
            FILE_OPEN,
            NOT_DIRECTORY,
        )
        .await?;
    client.dispose(doomed).await?;
    client.close(doomed).await?;
    assert!(mounts.missing("renamed.bin").await);

    drop(client);
    tunnel.stop().await;

    mounts.put("readonly.bin", b"kept").await?;
    let read_only_tunnel =
        aruna_cli::mount::tunnel::start_tunnel(aruna_cli::mount::tunnel::TunnelConfig {
            api_base: api_origin,
            bearer_token: mounts.token.clone(),
            bind_port: 0,
            read_only: true,
        })
        .await?;
    let mut read_only_client =
        SmbClient::login(read_only_tunnel.local_addr(), &mounts.keys, BUCKET).await?;
    let readable = read_only_client
        .open(
            "readonly.bin",
            READ_DATA | READ_ATTRIBUTES,
            FILE_OPEN,
            NOT_DIRECTORY,
        )
        .await?;
    assert_eq!(read_only_client.read_all(readable, 4).await?, b"kept");
    read_only_client.close(readable).await?;
    assert!(
        read_only_client
            .open("denied.bin", WRITER, FILE_CREATE, NOT_DIRECTORY)
            .await
            .is_err(),
        "read-only tunnel refuses writes even with a writable key"
    );
    drop(read_only_client);
    read_only_tunnel.stop().await;

    stop.cancel();
    smb_handle.wait_until_released().await;
    assert!(smb_handle.is_finished());
    assert_eq!(smb_handle.connection_count(), 0);
    rest_task.abort();
    let _ = rest_task.await;
    Ok(())
}

#[tokio::test]
async fn cloud_files_s3() -> TestResult<()> {
    let mounts = Mounts::start(false, None).await?;
    let result = cloud_steps(&mounts).await;
    mounts.shutdown().await;
    result
}

async fn cloud_steps(mounts: &Mounts) -> TestResult<()> {
    use aruna_cli::mount::placeholder::plan_chunks;
    use aruna_cli::mount::s3_store::{CloudBackend, S3Source};

    let big = pattern(200_000);
    mounts.put("proj/a.txt", b"hello cloud").await?;
    mounts.put("proj/sub/b.bin", &big).await?;

    let backend = CloudBackend::new(
        S3Source::from_client(mounts.s3.clone()),
        BUCKET.to_string(),
        "proj/".to_string(),
        false,
    );

    let root = backend.list_dir("").await?;
    assert_eq!(root.len(), 2);
    assert!(
        root.iter()
            .any(|entry| entry.name == "a.txt" && !entry.is_dir)
    );
    assert!(root.iter().any(|entry| entry.name == "sub" && entry.is_dir));

    let sub = backend.list_dir("sub").await?;
    assert_eq!(sub.len(), 1);
    assert_eq!(sub[0].name, "b.bin");
    assert_eq!(sub[0].size as usize, big.len());

    let mut hydrated = Vec::with_capacity(big.len());
    let pinned_etag = sub[0]
        .etag
        .as_deref()
        .expect("list_dir captures object ETag");
    for chunk in plan_chunks(0, big.len() as u64, big.len() as u64, 65_536) {
        let bytes = backend.fetch_range(&sub[0].key, pinned_etag, chunk).await?;
        hydrated.extend(bytes);
    }
    assert!(hydrated == big, "chunked range hydration matches source");
    assert!(
        backend
            .fetch_range(
                &sub[0].key,
                "\"stale-etag-mismatch\"",
                plan_chunks(0, 16, big.len() as u64, 65_536)[0],
            )
            .await
            .is_err(),
        "stale ETag fails closed instead of mixing versions"
    );

    let temp = tempfile::NamedTempFile::new()?;
    std::fs::write(temp.path(), b"uploaded via cloud files")?;
    let up_etag = match backend
        .upload_file(
            "proj/up.txt",
            temp.path(),
            aruna_cli::mount::s3_store::PutPrecondition::IfNoneMatch,
        )
        .await
    {
        aruna_cli::mount::s3_store::UploadOutcome::Uploaded(etag) => etag,
        other => return Err(format!("expected Uploaded, got {other:?}").into()),
    };
    assert_eq!(
        mounts.get("proj/up.txt").await?,
        b"uploaded via cloud files"
    );
    // Conditional PUT rejects creating over an existing key or updating with a stale ETag.
    assert!(matches!(
        backend
            .upload_file(
                "proj/up.txt",
                temp.path(),
                aruna_cli::mount::s3_store::PutPrecondition::IfNoneMatch,
            )
            .await,
        aruna_cli::mount::s3_store::UploadOutcome::Conflict(_)
    ));
    assert!(matches!(
        backend
            .upload_file(
                "proj/up.txt",
                temp.path(),
                aruna_cli::mount::s3_store::PutPrecondition::IfMatch("\"wrong-etag\"".into()),
            )
            .await,
        aruna_cli::mount::s3_store::UploadOutcome::Conflict(_)
    ));
    let up_etag = match backend
        .upload_file(
            "proj/up.txt",
            temp.path(),
            aruna_cli::mount::s3_store::PutPrecondition::IfMatch(up_etag),
        )
        .await
    {
        aruna_cli::mount::s3_store::UploadOutcome::Uploaded(etag) => etag,
        other => {
            return Err(
                format!("expected conditional If-Match upload to succeed, got {other:?}").into(),
            );
        }
    };
    // Conditional delete rejects a mismatched ETag so a newer source version is never deleted.
    assert!(
        backend
            .delete_if_match("proj/up.txt", "\"wrong-etag\"")
            .await
            .is_err()
    );
    assert_eq!(
        mounts.get("proj/up.txt").await?,
        b"uploaded via cloud files"
    );

    // Destination-fenced copy refuses to overwrite an existing key (If-None-Match: *).
    assert!(matches!(
        backend
            .copy_create("proj/up.txt", "proj/a.txt", &up_etag)
            .await,
        aruna_cli::mount::s3_store::CopyOutcome::Refused(_)
    ));
    assert_eq!(mounts.get("proj/a.txt").await?, b"hello cloud");

    let moved_etag = backend
        .rename_object("proj/up.txt", "proj/moved.txt", &up_etag)
        .await?;
    assert!(!moved_etag.is_empty());
    assert!(mounts.missing("proj/up.txt").await);
    assert_eq!(
        mounts.get("proj/moved.txt").await?,
        b"uploaded via cloud files"
    );

    backend
        .delete_if_match("proj/moved.txt", &moved_etag)
        .await?;
    assert!(mounts.missing("proj/moved.txt").await);

    // Non-empty folders are refused; once empty, marker identity guards conditional deletion.
    assert_eq!(
        backend.inspect_empty_dir("proj/sub/").await?,
        aruna_cli::mount::s3_store::DirState::NonEmpty
    );
    assert!(!mounts.missing("proj/sub/b.bin").await);
    backend.delete_object("proj/sub/b.bin").await?;
    assert!(mounts.missing("proj/sub/b.bin").await);
    assert_eq!(
        backend.inspect_empty_dir("proj/sub/").await?,
        aruna_cli::mount::s3_store::DirState::EmptyNoMarker
    );
    mounts.put("proj/sub/", b"").await?;
    let aruna_cli::mount::s3_store::DirState::EmptyWithMarker {
        etag: marker_etag,
        version_id: first_version,
    } = backend.inspect_empty_dir("proj/sub/").await?
    else {
        panic!("expected empty folder marker with strong ETag and version ID");
    };
    assert_eq!(
        backend
            .delete_dir_matched(
                "proj/sub/",
                "\"00000000000000000000000000000000\"",
                &first_version,
            )
            .await?,
        aruna_cli::mount::s3_store::DeleteMatch::Mismatch
    );
    assert!(!mounts.missing("proj/sub/").await);
    // Deleting and recreating an empty folder yields the same MD5 ETag but a new version ID;
    // replaying the stale delete must leave the recreated replacement folder intact.
    backend.delete_object("proj/sub/").await?;
    assert!(mounts.missing("proj/sub/").await);
    mounts.put("proj/sub/", b"").await?;
    let aruna_cli::mount::s3_store::DirState::EmptyWithMarker {
        etag: replaced_etag,
        version_id: replaced_version,
    } = backend.inspect_empty_dir("proj/sub/").await?
    else {
        panic!("expected recreated empty folder marker with strong ETag and version ID");
    };
    assert_eq!(replaced_etag, marker_etag);
    assert_ne!(replaced_version, first_version);
    assert_eq!(
        backend
            .delete_dir_matched("proj/sub/", &marker_etag, &first_version)
            .await?,
        aruna_cli::mount::s3_store::DeleteMatch::Mismatch
    );
    assert!(!mounts.missing("proj/sub/").await);
    assert_eq!(
        backend
            .delete_dir_matched("proj/sub/", &replaced_etag, &replaced_version)
            .await?,
        aruna_cli::mount::s3_store::DeleteMatch::Deleted
    );
    assert!(mounts.missing("proj/sub/").await);

    let readonly = CloudBackend::new(
        S3Source::from_client(mounts.s3.clone()),
        BUCKET.to_string(),
        "proj/".to_string(),
        true,
    );
    assert!(matches!(
        readonly
            .upload_file(
                "proj/ro.txt",
                temp.path(),
                aruna_cli::mount::s3_store::PutPrecondition::IfNoneMatch,
            )
            .await,
        aruna_cli::mount::s3_store::UploadOutcome::Failed(_)
    ));
    assert!(
        readonly
            .rename_object("proj/a.txt", "proj/x.txt", &moved_etag)
            .await
            .is_err()
    );
    assert!(readonly.delete_object("proj/a.txt").await.is_err());
    Ok(())
}
