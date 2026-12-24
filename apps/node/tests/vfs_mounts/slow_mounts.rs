//! Files whose bytes take long to copy, on a real bucket: what other people do meanwhile, what
//! a change over S3 does to them, and that a refused or dropped one leaves nothing behind.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::sync::Arc;

use aruna_core::keyspaces::BLOB_CLEANUP_KEYSPACE;
use aruna_core::operation::Operation;
use aruna_core::structs::storage::blob::BlobCleanupWork;
use aruna_core::structs::storage::vfs::{BucketScope, HandleKind, NfsMountTarget};
use aruna_core::vfs_effects::{ShareMode, VfsEffect, VfsEvent, VfsProtocol};
use aruna_ops_data::s3::object::put::{PreparePutInput, PreparePutOperation, PutObjectConfig};
use aruna_ops_data::vfs::io::{OpenInput, OpenResult};
use aruna_ops_data::vfs::mutate::RenameInput;
use aruna_ops_data::vfs::{
    BucketScopeOperation, VfsAccessContext, VfsError, VfsOpenOperation, VfsRenameOperation,
    stage_scope,
};
use aruna_runner::driver::{chunked_body, drive, node_routing};
use aruna_runner::testing::scan_prefix;
use aruna_smb::{ArunaSmbBackend, Disposition, ObjectKind, OpenRequest, Scope, SmbBackend};
use aruna_smb::{WriteMode, WriteRequest};
use futures_util::FutureExt;
use tokio::sync::Semaphore;
use tokio::task::JoinHandle;
use ulid::Ulid;

use super::smb_client::WRITER;
use super::{BUCKET, Mounts};
use crate::shared::{TestResult, WAIT_CAP, wait_until};

/// A mounted bucket, a write whose bytes wait until the test lets them go, and another person
/// who uses the bucket over SMB.
struct SlowCopy<'a> {
    mounts: &'a Mounts,
    scope: BucketScope,
    other: (ArunaSmbBackend, Scope),
    /// Gets a permit once the write asks for its first bytes.
    asked: Arc<Semaphore>,
    /// A permit lets the bytes go.
    gate: Arc<Semaphore>,
}

type Copying<T> = JoinHandle<Result<T, VfsError>>;

impl<'a> SlowCopy<'a> {
    async fn new(mounts: &'a Mounts) -> TestResult<Self> {
        let context = mounts.seed.context.clone();
        Ok(Self {
            mounts,
            scope: drive(BucketScopeOperation::new(BUCKET), &context).await?,
            other: mounts.smb_caller(context).await?,
            asked: Arc::new(Semaphore::new(0)),
            gate: Arc::new(Semaphore::new(0)),
        })
    }

    fn access(&self) -> TestResult<VfsAccessContext> {
        Ok(VfsAccessContext {
            realm_id: self.mounts.seed.realm_id,
            node_id: self.mounts.seed.net.node_id(),
            access_key: self.mounts.keys.access_key_id.clone(),
            protocol: VfsProtocol::Smb,
            target: NfsMountTarget::for_bucket(&self.scope.bucket, self.scope.incarnation)?,
            read_only: false,
            now_ms: aruna_clock::unix_timestamp_millis(),
        })
    }

    /// Opens `key` for the slow write itself, which shares it with everybody.
    async fn open(&self, key: &str, create: bool) -> TestResult<OpenResult> {
        let context = self.access()?;
        let input = OpenInput {
            key: key.to_string(),
            kind: HandleKind::File,
            create,
            exclusive: false,
            write: true,
            share: ShareMode {
                read_access: true,
                write_access: true,
                delete_access: false,
                share_read: true,
                share_write: true,
                share_delete: true,
            },
            delete_on_close: false,
            open_id: Ulid::generate(),
            stable: false,
            mode: 0,
            mount_id: Ulid::nil(),
            stage_scope: stage_scope(&context.access_key),
            context,
        };
        Ok(drive(VfsOpenOperation::new(input), &self.mounts.seed.context).await?)
    }

    /// The prepared write of `data` to `key`, which waits at its first bytes.
    async fn put(&self, key: &str, data: &'static [u8]) -> TestResult<PutObjectConfig> {
        let context = &self.mounts.seed.context;
        let size = data.len() as u64;
        let prepare = PreparePutOperation::new(PreparePutInput {
            realm_id: self.mounts.seed.realm_id,
            node_id: self.mounts.seed.net.node_id(),
            user_id: self.mounts.seed.user_id,
            bucket: BUCKET.to_string(),
            key: key.to_string(),
            content_length: size,
            exists: false,
            preassigned_version_id: None,
            routing: node_routing(context),
        });
        let (asked, gate) = (self.asked.clone(), self.gate.clone());
        let body = chunked_body::<VfsError, _, _>(size, size, move |_, _| {
            let (asked, gate) = (asked.clone(), gate.clone());
            async move {
                asked.add_permits(1);
                let _open = gate.acquire().await;
                Ok(Some(bytes::Bytes::from_static(data)))
            }
        });
        Ok(drive(prepare, context).await?.into_config(Some(body)))
    }

    /// The move of `before.bin` with `data` to `after.bin`.
    async fn rename(&self, data: &'static [u8]) -> TestResult<VfsRenameOperation> {
        self.mounts.put("before.bin", data).await?;
        let opened = self.open("before.bin", false).await?;
        let input = RenameInput {
            context: self.access()?,
            from: "before.bin".to_string(),
            to: "after.bin".to_string(),
            kind: HandleKind::File,
            identity: opened.identity,
            handle_id: None,
            instance_id: Some(opened.instance_id),
            replace: false,
            attempt_id: Ulid::generate(),
            stage: None,
            source_version: None,
        };
        let put = self.put("after.bin", data).await?;
        Ok(VfsRenameOperation::new(input).with_destination_put(put))
    }

    /// Runs `change` until it asks for its first bytes.
    async fn begin<O>(&self, change: O) -> TestResult<Copying<O::Output>>
    where
        O: Operation<Error = VfsError, Output: 'static> + 'static,
    {
        let context = self.mounts.seed.context.clone();
        let mut running = tokio::spawn(async move { drive(change, &context).await });
        tokio::select! {
            ended = &mut running => Err(format!("ended without its bytes: {ended:?}").into()),
            asked = self.asked.acquire() => {
                asked?.forget();
                Ok(running)
            }
        }
    }

    /// Whether the lock of the bucket is free right now.
    async fn unlocked(&self) -> bool {
        let Some(vfs) = self.mounts.seed.context.vfs_handle.as_ref() else {
            return false;
        };
        let scope = self.scope.clone();
        let acquire = vfs.execute(VfsEffect::AcquirePermit { scope });
        let permit = tokio::task::unconstrained(acquire).now_or_never();
        let Some(VfsEvent::PermitAcquired { permit_id }) = permit else {
            return false;
        };
        vfs.execute(VfsEffect::ReleasePermit { permit_id }).await;
        true
    }

    async fn smb_open(&self, path: &str, disposition: Disposition) -> TestResult<u64> {
        let (smb, scope) = &self.other;
        let kind = match path.is_empty() {
            true => ObjectKind::Directory,
            false => ObjectKind::File,
        };
        let request = OpenRequest {
            path: path.to_string(),
            disposition,
            kind: Some(kind),
            granted: WRITER,
            share_access: 7,
            delete_on_close: false,
        };
        Ok(smb.open(scope, request).await?.handle)
    }

    /// The other person opens, creates, renames and lists files of the same bucket.
    async fn work(&self) -> TestResult<()> {
        if !self.unlocked().await {
            return Err("the bucket stays locked while the bytes of one file move".into());
        }
        let (smb, scope) = &self.other;
        self.mounts.put("other.txt", b"there before").await?;
        let opened = self.smb_open("other.txt", Disposition::Open).await?;
        let created = self.smb_open("created.txt", Disposition::Create).await?;
        let write = WriteRequest {
            offset: Some(0),
            data: b"made meanwhile"[..].into(),
            mode: WriteMode::Overwrite,
            through: false,
        };
        smb.write(scope, created, write).await?;
        smb.close(scope, created).await?;
        smb.rename(scope, opened, "moved.txt", false).await?;
        smb.close(scope, opened).await?;
        let root = self.smb_open("", Disposition::Open).await?;
        let listed = smb.list(scope, root, None).await?;
        let names: Vec<_> = listed.entries.into_iter().map(|entry| entry.name).collect();
        for name in ["created.txt", "moved.txt"] {
            assert!(names.iter().any(|found| found == name), "{names:?}");
        }
        assert_eq!(self.mounts.get("created.txt").await?, b"made meanwhile");
        Ok(())
    }

    /// Whether bytes lie in the backend that no version has taken yet.
    async fn unowned(&self) -> bool {
        let storage = &self.mounts.seed.context.storage_handle;
        let rows = scan_prefix(storage, BLOB_CLEANUP_KEYSPACE, &[]).await;
        rows.iter().any(|(_, value)| {
            let work = BlobCleanupWork::from_bytes(value.as_ref());
            matches!(work, Ok(BlobCleanupWork::ReconcileReservation { .. }))
        })
    }

    /// Whether the bucket is free again, with no unfinished save and no bytes without an owner.
    async fn settled(&self) -> bool {
        let Some(vfs) = self.mounts.seed.context.vfs_handle.as_ref() else {
            return false;
        };
        let scope = self.scope.clone();
        let attempts = vfs.execute(VfsEffect::ActiveAttempts { scope }).await;
        attempts == (VfsEvent::Attempts { ids: Vec::new() })
            && !self.unowned().await
            && self.unlocked().await
    }
}

#[tokio::test]
async fn rename_frees_bucket() -> TestResult<()> {
    let mounts = Mounts::start(false, None).await?;
    let result = rename_steps(&mounts).await;
    mounts.shutdown().await;
    result
}

/// While the bytes of a large file are copied to its new name, the bucket stays usable.
async fn rename_steps(mounts: &Mounts) -> TestResult<()> {
    let slow = SlowCopy::new(mounts).await?;
    let data = b"bytes of a slow rename";
    let renaming = slow.begin(slow.rename(data).await?).await?;
    let worked = slow.work().await;
    slow.gate.add_permits(1);
    renaming.await??;
    worked?;
    assert_eq!(mounts.get("after.bin").await?, data);
    assert!(mounts.missing("before.bin").await, "the old name is gone");
    assert!(slow.settled().await, "the rename leaves nothing behind");
    Ok(())
}

#[tokio::test]
async fn deleted_source_refused() -> TestResult<()> {
    let mounts = Mounts::start(false, None).await?;
    let result = deleted_steps(&mounts).await;
    mounts.shutdown().await;
    result
}

/// A file that S3 deletes while its bytes are copied is not renamed, and the copy goes.
async fn deleted_steps(mounts: &Mounts) -> TestResult<()> {
    let slow = SlowCopy::new(mounts).await?;
    let change = slow.rename(b"bytes of a deleted file").await?;
    let renaming = slow.begin(change).await?;
    mounts.delete("before.bin").await?;
    slow.gate.add_permits(1);
    assert_eq!(renaming.await?, Err(VfsError::StaleHandle));
    assert!(mounts.missing("after.bin").await, "no copy is published");
    assert!(slow.settled().await, "the rename leaves nothing behind");
    Ok(())
}

#[tokio::test]
async fn revoked_rename_refused() -> TestResult<()> {
    let mounts = Mounts::start(false, None).await?;
    let result = revoked_steps(&mounts).await;
    mounts.shutdown().await;
    result
}

/// The rights of the caller count when the rename commits, also after a long copy.
async fn revoked_steps(mounts: &Mounts) -> TestResult<()> {
    let slow = SlowCopy::new(mounts).await?;
    let change = slow.rename(b"bytes of a revoked key").await?;
    let renaming = slow.begin(change).await?;
    mounts.revoke_key().await?;
    slow.gate.add_permits(1);
    assert_eq!(renaming.await?, Err(VfsError::Denied));
    assert!(slow.settled().await, "the rename leaves nothing behind");
    Ok(())
}

#[tokio::test]
async fn dropped_rename_ends() -> TestResult<()> {
    let mounts = Mounts::start(false, None).await?;
    let result = dropped_steps(&mounts).await;
    mounts.shutdown().await;
    result
}

/// A client that goes away while its rename copies the file leaves no lock and no bytes behind.
async fn dropped_steps(mounts: &Mounts) -> TestResult<()> {
    let slow = SlowCopy::new(mounts).await?;
    let (smb, scope) = &slow.other;
    mounts.put("before.bin", &vec![7; 8 << 20]).await?;
    let file = slow.smb_open("before.bin", Disposition::Open).await?;
    let copying = async {
        while !slow.unowned().await {
            tokio::task::yield_now().await;
        }
    };
    tokio::select! {
        biased;
        () = copying => {}
        _ = smb.rename(scope, file, "after.bin", false) => {
            return Err("the rename ended before its copy was seen".into());
        }
    }
    wait_until("the dropped rename ends", WAIT_CAP, || async {
        mounts.exists("after.bin").await && slow.settled().await
    })
    .await
}
