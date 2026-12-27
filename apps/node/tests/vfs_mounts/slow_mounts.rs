//! Files whose bytes take long to copy, on a real bucket: what other people do meanwhile, what
//! a change over S3 does to them, and that a refused or dropped one leaves nothing behind.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::sync::Arc;

use aruna_api::routes::info::{RealmQuotaConfig, RealmQuotaOverride};
use aruna_core::keyspaces::{BLOB_CLEANUP_KEYSPACE, NFS_STATE_KEYSPACE};
use aruna_core::operation::Operation;
use aruna_core::structs::identity::auth::AuthContext;
use aruna_core::structs::storage::blob::BlobCleanupWork;
use aruna_core::structs::storage::vfs::{
    BucketScope, FileIdentity, HandleIdentity, HandleKind, NfsMountTarget, PendingCloseRecord,
    StageBase, VfsBootState, VfsKey, VfsRecord,
};
use aruna_core::vfs_effects::{ShareMode, VfsEffect, VfsEvent, VfsProtocol};
use aruna_nfs::{IoState, NfsBackend, NfsStat4, ObjectRef, StableHow};
use aruna_ops_data::s3::object::put::{PreparePutInput, PreparePutOperation, PutObjectConfig};
use aruna_ops_data::vfs::io::{OpenInput, OpenResult, StageChange, WriteInput, WriteStable};
use aruna_ops_data::vfs::mutate::RenameInput;
use aruna_ops_data::vfs::publish::PublishInput;
use aruna_ops_data::vfs::{
    BucketScopeOperation, DrainClosesOperation, InstanceTarget, LiveStageOperation,
    LookupInstanceOperation, SweepVfsOperation, VfsAccessContext, VfsError, VfsOpenOperation,
    VfsPublishOperation, VfsRenameOperation, VfsWriteOperation, stage_scope,
};
use aruna_runner::driver::{chunked_body, drive, node_routing};
use aruna_runner::testing::{read_value, scan_prefix, write_value};
use aruna_smb::{ArunaSmbBackend, Disposition, ObjectKind, OpenRequest, Scope, SmbBackend};
use aruna_smb::{BackendError, WriteMode, WriteRequest};
use futures_util::FutureExt;
use reqwest::StatusCode;
use tokio::sync::Semaphore;
use tokio::task::JoinHandle;
use ulid::Ulid;

use super::shared_mounts::smb_edit;
use super::shared_mounts::{checkpoints, cold_start, kept_stages, nfs_creator, nfs_writer};
use super::smb_client::WRITER;
use super::{BUCKET, HostKey, Mounts, answered, drop_publishing};
use crate::shared::{TestResult, WAIT_CAP, wait_until};

/// A mounted bucket, a write whose bytes wait until the test lets them go, and another person
/// who uses the bucket over SMB.
struct SlowCopy<'a> {
    mounts: &'a Mounts,
    scope: BucketScope,
    other: (ArunaSmbBackend, Scope),
    /// Gets a permit once the write asks for its first bytes.
    asked: Arc<Semaphore>,
    /// A permit lets the bytes of one write go.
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

    /// Opens `key` as `open_id` for the slow write itself, which shares it with everybody.
    async fn open(&self, key: &str, open_id: Ulid) -> TestResult<OpenResult> {
        let context = self.access()?;
        let input = OpenInput {
            key: key.to_string(),
            kind: HandleKind::File,
            create: false,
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
            open_id,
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
                if let Ok(open) = gate.acquire().await {
                    open.forget();
                }
                Ok(Some(bytes::Bytes::from_static(data)))
            }
        });
        Ok(drive(prepare, context).await?.into_config(Some(body)))
    }

    /// The move of `from` with `data` to `after.bin`.
    async fn rename(&self, from: &str, data: &'static [u8]) -> TestResult<VfsRenameOperation> {
        self.mounts.put(from, data).await?;
        let opened = self.open(from, Ulid::generate()).await?;
        let input = RenameInput {
            context: self.access()?,
            from: from.to_string(),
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

    /// The move of the new file `from`, which holds `data` and is not saved yet, over the file
    /// `after.bin`.
    async fn replace(&self, from: &str, data: &'static [u8]) -> TestResult<VfsRenameOperation> {
        let context = &self.mounts.seed.context;
        let target = InstanceTarget::Key(from.to_string());
        let lookup = LookupInstanceOperation::new(self.scope.clone(), target);
        let found = drive(lookup, context).await?;
        let found = found.ok_or("nobody holds the file open")?;
        let handle_id = found.handle_id.ok_or("the file has no handle")?;
        let stage = LiveStageOperation::new(self.scope.clone(), handle_id);
        let input = RenameInput {
            context: self.access()?,
            from: from.to_string(),
            to: "after.bin".to_string(),
            kind: HandleKind::File,
            identity: found.identity,
            handle_id: Some(handle_id),
            instance_id: Some(found.instance_id),
            replace: true,
            attempt_id: Ulid::generate(),
            stage: drive(stage, context).await?,
            source_version: None,
        };
        let put = self.put("after.bin", data).await?;
        Ok(VfsRenameOperation::new(input)
            .with_destination_put(put)
            .with_source_edit(found.edit_generation, found.logical_size))
    }

    /// The save of `key` with the edits it holds now, which give the file `data`; the group may
    /// hold `ceiling` bytes.
    async fn save(
        &self,
        key: &str,
        data: &'static [u8],
        ceiling: Option<u64>,
    ) -> TestResult<VfsPublishOperation> {
        let target = InstanceTarget::Key(key.to_string());
        let lookup = LookupInstanceOperation::new(self.scope.clone(), target);
        let found = drive(lookup, &self.mounts.seed.context).await?;
        let found = found.ok_or("nobody holds the file open")?;
        let base = match (found.identity, found.base_version) {
            (HandleIdentity::File(FileIdentity::Unpublished { token, predecessor }), _) => {
                StageBase::Unpublished { token, predecessor }
            }
            (HandleIdentity::File(FileIdentity::Committed { life_id }), Some(version_id)) => {
                StageBase::Committed {
                    version_id,
                    life_id,
                }
            }
            other => return Err(format!("no file to save: {other:?}").into()),
        };
        let input = PublishInput {
            context: self.access()?,
            instance_id: found.instance_id,
            key: key.to_string(),
            handle_id: found.handle_id,
            base,
            replaces: false,
            stage: None,
            logical_size: found.logical_size,
            attempt_id: Ulid::generate(),
            updates: Vec::new(),
            expected_edit: Some(found.edit_generation),
            require_writerless: false,
        };
        let mut put = self.put(key, data).await?;
        put.quota_ceiling = ceiling.or(put.quota_ceiling);
        Ok(VfsPublishOperation::new(input, put))
    }

    /// Creates `key` over SMB with `data`, which nobody has saved yet.
    async fn create(&self, key: &str, data: &'static [u8]) -> TestResult<u64> {
        let (smb, scope) = &self.other;
        let created = self.smb_open(key, Disposition::Create).await?;
        smb.write(scope, created, overwrite(data)).await?;
        Ok(created)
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
        let created = self.create("created.txt", b"made meanwhile").await?;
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

/// An SMB write of `data` at the start of a file.
fn overwrite(data: &'static [u8]) -> WriteRequest {
    WriteRequest {
        offset: Some(0),
        data: data.into(),
        mode: WriteMode::Overwrite,
        through: false,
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
    let renaming = slow.begin(slow.rename("before.bin", data).await?).await?;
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
async fn renamed_writer_saved() -> TestResult<()> {
    for writes in [true, false] {
        let mounts = Mounts::start(false, None).await?;
        let result = renamed_writer_steps(&mounts, writes).await;
        mounts.shutdown().await;
        result.map_err(|error| format!("writes {writes}: {error}"))?;
    }
    Ok(())
}

/// A rename copies the new file of an NFS writer over another one. The writer closes the file
/// meanwhile, or `writes` once more before: it hears no error, and the new name gets it all.
async fn renamed_writer_steps(mounts: &Mounts, writes: bool) -> TestResult<()> {
    let slow = SlowCopy::new(mounts).await?;
    let (_, mount) = mounts.bind_host(&HostKey::generate()?).await?;
    mounts.put("after.bin", b"replaced file").await?;
    let draft = ("draft.bin", &b"draft"[..]);
    let (nfs, caller, object, owner) = nfs_creator(mounts, &mount, draft).await?;
    let state = IoState::Open {
        owner: owner.clone(),
        lock_owner: None,
    };
    let change = slow.replace("draft.bin", b"draft").await?;
    let renaming = slow.begin(change).await?;
    let writer = async {
        if writes {
            let data = b"DRAFT"[..].into();
            nfs.write(&caller, object, &state, 0, data, StableHow::Unstable)
                .await?;
        }
        nfs.close(&caller, object, &owner).await
    };
    let renamed = async {
        slow.gate.add_permits(1);
        renaming.await
    };
    let (written, renamed) = tokio::join!(writer, renamed);
    renamed??;
    assert_eq!(written, Ok(()));
    let data = if writes { b"DRAFT" } else { b"draft" };
    assert_eq!(mounts.get("after.bin").await?, data);
    assert!(mounts.missing("draft.bin").await, "the old name is gone");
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
    let change = slow.rename("before.bin", b"bytes of a deleted file");
    let change = change.await?;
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
    let change = slow.rename("before.bin", b"bytes of a revoked key");
    let change = change.await?;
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

#[tokio::test]
async fn late_checkpoint_moves() -> TestResult<()> {
    let mounts = Mounts::start(false, None).await?;
    let result = late_move_steps(&mounts).await;
    mounts.shutdown().await;
    result
}

/// An NFS writer opens a file while a rename copies it, and its first edit is stored for good.
/// The rename takes that edit along, so a restart shows it under the new name.
async fn late_move_steps(mounts: &Mounts) -> TestResult<()> {
    let slow = SlowCopy::new(mounts).await?;
    let stage_dir = mounts.seed.vfs_stage.clone().ok_or("no stage folder")?;
    let (_, mount) = mounts.bind_host(&HostKey::generate()?).await?;
    let change = slow.rename("shared.txt", b"first version").await?;
    let renaming = slow.begin(change).await?;
    let context = mounts.seed.context.clone();
    let (nfs, caller, object, _) = nfs_writer(mounts, context, &mount, Some(b"EDIT!")).await?;
    slow.gate.add_permits(1);
    if renaming.await? == Err(VfsError::Conflict) {
        // The server tells an NFS client to come back, which then renames the file as it is now.
        let root = ObjectRef {
            object_id: caller.export.root,
            ..object
        };
        let renamed = nfs.rename(&caller, root, "shared.txt", root, "after.bin");
        renamed.await.map_err(|status| format!("{status:?}"))?;
    }
    assert_eq!(mounts.get("after.bin").await?, b"first version");
    let (_, report) = cold_start(mounts, &stage_dir).await?;
    assert_eq!((report.restored, report.retained), (1, 0), "{report:?}");
    assert!(slow.settled().await, "the rename leaves nothing behind");
    Ok(())
}

#[tokio::test]
async fn empty_file_saved() -> TestResult<()> {
    let mounts = Mounts::start(false, None).await?;
    let result = empty_steps(&mounts).await;
    mounts.shutdown().await;
    result
}

/// A file cut to zero bytes is saved like any other.
async fn empty_steps(mounts: &Mounts) -> TestResult<()> {
    let slow = SlowCopy::new(mounts).await?;
    let (smb, scope) = &slow.other;
    mounts.put("shared.txt", b"first version").await?;
    let cut = slow.smb_open("shared.txt", Disposition::Overwrite).await?;
    smb.flush(scope, cut).await?;
    assert_eq!(mounts.get("shared.txt").await?, b"");
    assert!(slow.settled().await, "the save leaves nothing behind");
    Ok(())
}

#[tokio::test]
async fn late_checkpoint_saved() -> TestResult<()> {
    let mounts = Mounts::start(false, None).await?;
    let result = late_save_steps(&mounts).await;
    mounts.shutdown().await;
    result
}

/// An NFS writer stores the edits of a file for good while a save of the same edits is prepared.
/// The save takes that copy along, so a restart does not keep saved edits as lost ones.
async fn late_save_steps(mounts: &Mounts) -> TestResult<()> {
    let slow = SlowCopy::new(mounts).await?;
    let (smb, scope) = &slow.other;
    let stage_dir = mounts.seed.vfs_stage.clone().ok_or("no stage folder")?;
    mounts.put("shared.txt", b"first version").await?;
    let (_, mount) = mounts.bind_host(&HostKey::generate()?).await?;
    let context = mounts.seed.context.clone();
    let (nfs, caller, object, _) = nfs_writer(mounts, context, &mount, None).await?;
    smb_edit(smb, scope, "shared.txt", (0, b"EDIT!")).await?;
    let save = slow.save("shared.txt", b"EDIT! version", None).await?;
    let stored = nfs.commit(&caller, object, 0, 0).await;
    stored.map_err(|status| format!("{status:?}"))?;
    let saving = slow.begin(save).await?;
    slow.gate.add_permits(1);
    saving.await??;
    assert_eq!(mounts.get("shared.txt").await?, b"EDIT! version");
    let (_, report) = cold_start(mounts, &stage_dir).await?;
    assert_eq!((report.restored, report.retained), (0, 0), "{report:?}");
    assert!(slow.settled().await, "the save leaves nothing behind");
    Ok(())
}

#[tokio::test]
async fn save_frees_bucket() -> TestResult<()> {
    let mounts = Mounts::start(false, None).await?;
    let result = save_steps(&mounts).await;
    mounts.shutdown().await;
    result
}

/// While the bytes of a large file are saved, the bucket and the file itself stay usable; only a
/// new name or a removal of that file waits until it is saved.
async fn save_steps(mounts: &Mounts) -> TestResult<()> {
    let slow = SlowCopy::new(mounts).await?;
    let (smb, scope) = &slow.other;
    let data = b"bytes of a slow save";
    slow.create("saved.bin", data).await?;
    let save = slow.save("saved.bin", data, None).await?;
    let saving = slow.begin(save).await?;
    let meanwhile = async {
        slow.work().await?;
        let opened = slow.smb_open("saved.bin", Disposition::Open).await?;
        let renamed = smb.rename(scope, opened, "taken.bin", false).await;
        Ok::<_, Box<dyn std::error::Error>>((opened, renamed))
    };
    let meanwhile = meanwhile.await;
    slow.gate.add_permits(1);
    saving.await??;
    let (opened, renamed) = meanwhile?;
    assert_eq!(renamed, Err(BackendError::Sharing));
    assert_eq!(mounts.get("saved.bin").await?, data);
    smb.rename(scope, opened, "taken.bin", false).await?;
    assert_eq!(mounts.get("taken.bin").await?, data);
    assert!(slow.settled().await, "the save leaves nothing behind");
    Ok(())
}

#[tokio::test]
async fn second_save_follows() -> TestResult<()> {
    let mounts = Mounts::start(false, None).await?;
    let result = second_steps(&mounts).await;
    mounts.shutdown().await;
    result
}

/// Two people save the same file at the same time: the edits of the first are saved once, and
/// what the second writes meanwhile is saved after them.
async fn second_steps(mounts: &Mounts) -> TestResult<()> {
    let slow = SlowCopy::new(mounts).await?;
    let (smb, scope) = &slow.other;
    mounts.put("shared.txt", b"first version").await?;
    smb_edit(smb, scope, "shared.txt", (0, b"EDIT!")).await?;
    let second = slow.smb_open("shared.txt", Disposition::Open).await?;
    for (later, versions) in [(None, 2), (Some(&b"NEWER"[..]), 4)] {
        let data = match later {
            None => b"EDIT! version",
            Some(_) => {
                smb.write(scope, second, overwrite(b"AGAIN")).await?;
                b"AGAIN version"
            }
        };
        let save = slow.save("shared.txt", data, None).await?;
        let saving = slow.begin(save).await?;
        let second_save = async {
            if let Some(later) = later {
                smb.write(scope, second, overwrite(later)).await?;
            }
            smb.flush(scope, second).await
        };
        let first_save = async {
            slow.gate.add_permits(1);
            saving.await
        };
        let (second_save, first_save) = tokio::join!(second_save, first_save);
        second_save?;
        first_save??;
        let listed = mounts.s3.list_object_versions().bucket(BUCKET);
        let listed = listed.prefix("shared.txt").send().await?;
        assert_eq!(listed.versions().len(), versions);
    }
    assert_eq!(mounts.get("shared.txt").await?, b"NEWER version");
    assert!(slow.settled().await, "the saves leave nothing behind");
    Ok(())
}

#[tokio::test]
async fn changed_save_retained() -> TestResult<()> {
    for (nfs, deleted) in [(false, false), (false, true), (true, false), (true, true)] {
        let mounts = Mounts::start(false, None).await?;
        let result = changed_steps(&mounts, nfs, deleted).await;
        mounts.shutdown().await;
        result.map_err(|error| format!("NFS {nfs}, deleted {deleted}: {error}"))?;
    }
    Ok(())
}

/// A file that S3 replaces or deletes while a close copies its edit: the close reports the
/// refused edit, recovery keeps it and S3 keeps its own change.
async fn changed_steps(mounts: &Mounts, nfs: bool, deleted: bool) -> TestResult<()> {
    let slow = SlowCopy::new(mounts).await?;
    let (smb, scope) = &slow.other;
    let context = mounts.seed.context.clone();
    let vfs = context.vfs_handle.as_ref().ok_or("no file servers")?;
    mounts.put("shared.txt", b"first version").await?;
    let (_, mount) = mounts.bind_host(&HostKey::generate()?).await?;
    let mut writer = None;
    let mut edit = None;
    match nfs {
        true => writer = Some(nfs_writer(mounts, context.clone(), &mount, Some(b"EDIT!")).await?),
        false => edit = Some(smb_edit(smb, scope, "shared.txt", (0, b"EDIT!")).await?),
    }
    // The close copies its bytes without the lock of the bucket, which this test holds.
    let bucket = slow.scope.clone();
    let permit = vfs.execute(VfsEffect::AcquirePermit { scope: bucket });
    let VfsEvent::PermitAcquired { permit_id } = permit.await else {
        return Err("the lock of the bucket is not free".into());
    };
    let closing = async {
        match (&writer, edit) {
            (Some((backend, caller, object, owner)), _) => {
                backend.close(caller, *object, owner).await.is_err()
            }
            (None, Some(handle)) => smb.close(scope, handle).await.is_err(),
            (None, None) => false,
        }
    };
    let changing = async {
        let copying = wait_until("the close copies its bytes", WAIT_CAP, || async {
            let scope = slow.scope.clone();
            let attempts = vfs.execute(VfsEffect::ActiveAttempts { scope }).await;
            matches!(attempts, VfsEvent::Attempts { ids } if !ids.is_empty())
        });
        let copying = copying.await;
        let changed = match deleted {
            true => mounts.delete("shared.txt").await,
            false => mounts.put("shared.txt", b"NEWER version").await,
        };
        vfs.execute(VfsEffect::ReleasePermit { permit_id }).await;
        copying.and(changed)
    };
    let (refused, changed) = tokio::join!(closing, changing);
    changed?;
    assert!(refused, "the close reports the refused edit");
    wait_until("recovery keeps the edit", WAIT_CAP, || async {
        let kept = kept_stages(mounts).await;
        kept.is_ok_and(|kept| kept == ["shared.txt: lost_life"])
    })
    .await?;
    let files = checkpoints(mounts.seed.vfs_stage.as_ref().ok_or("no stage folder")?)?;
    let (path, _) = files.first().ok_or("the edit left no checkpoint")?;
    assert_eq!(std::fs::read(path)?, b"EDIT! version");
    match deleted {
        true => assert!(mounts.missing("shared.txt").await),
        false => assert_eq!(mounts.get("shared.txt").await?, b"NEWER version"),
    }
    assert!(
        slow.settled().await,
        "the refused save leaves nothing behind"
    );
    Ok(())
}

#[tokio::test]
async fn refused_save_cleans() -> TestResult<()> {
    let mounts = Mounts::start(false, None).await?;
    let result = refused_steps(&mounts).await;
    mounts.shutdown().await;
    result
}

/// A save that a full group or lost rights refuse after its bytes were copied leaves nothing.
async fn refused_steps(mounts: &Mounts) -> TestResult<()> {
    let slow = SlowCopy::new(mounts).await?;
    let data = b"bytes nobody may save";
    slow.create("refused.bin", data).await?;
    let save = slow.save("refused.bin", data, Some(1)).await?;
    let saving = slow.begin(save).await?;
    slow.gate.add_permits(1);
    assert_eq!(saving.await?, Err(VfsError::QuotaExceeded));
    assert!(mounts.missing("refused.bin").await, "nothing is published");
    assert!(slow.settled().await, "a full group leaves nothing behind");

    let save = slow.save("refused.bin", data, None).await?;
    let saving = slow.begin(save).await?;
    mounts.revoke_key().await?;
    slow.gate.add_permits(1);
    assert_eq!(saving.await?, Err(VfsError::Denied));
    assert!(slow.settled().await, "lost rights leave nothing behind");
    Ok(())
}

#[tokio::test]
async fn dropped_save_ends() -> TestResult<()> {
    let mounts = Mounts::start(false, None).await?;
    let result = dropped_save_steps(&mounts).await;
    mounts.shutdown().await;
    result
}

/// A client that goes away while its save copies the file still gets the file saved.
async fn dropped_save_steps(mounts: &Mounts) -> TestResult<()> {
    let slow = SlowCopy::new(mounts).await?;
    let (smb, scope) = &slow.other;
    mounts.put("shared.txt", b"first version").await?;
    let edit = smb_edit(smb, scope, "shared.txt", (0, b"EDIT!")).await?;
    drop_publishing(&mounts.seed.context, smb.flush(scope, edit)).await?;
    wait_until("the dropped save ends", WAIT_CAP, || async {
        let saved = mounts.get("shared.txt").await;
        saved.is_ok_and(|saved| saved == b"EDIT! version") && slow.settled().await
    })
    .await
}

#[tokio::test]
async fn dropped_open_ends() -> TestResult<()> {
    let mounts = Mounts::start(false, None).await?;
    let result = dropped_open_steps(&mounts).await;
    mounts.shutdown().await;
    result
}

/// An open of a file that is being deleted first ends the queued saves of the bucket. A client
/// that goes away meanwhile leaves such a save to its end, so the saved file stays usable.
async fn dropped_open_steps(mounts: &Mounts) -> TestResult<()> {
    let slow = SlowCopy::new(mounts).await?;
    let (smb, scope) = &slow.other;
    let context = &mounts.seed.context;
    mounts.put("queued.txt", b"first version").await?;
    let open_id = Ulid::generate();
    let opened = slow.open("queued.txt", open_id).await?;
    let write = WriteInput {
        context: slow.access()?,
        key: "queued.txt".to_string(),
        instance_id: opened.instance_id,
        owner_id: 1,
        change: StageChange::Write {
            offset: 0,
            data: b"EDIT!".to_vec(),
            append: false,
        },
        stable: WriteStable::Unstable,
        anonymous: false,
        checkpoint: None,
    };
    drive(VfsWriteOperation::new(write), context).await?;
    let storage = &context.storage_handle;
    let boot = read_value(storage, NFS_STATE_KEYSPACE, VfsKey::Boot.to_bytes()?).await;
    let boot = boot.map(|row| VfsBootState::from_bytes(&row)).transpose()?;
    let user = mounts.seed.user_id;
    let queued = PendingCloseRecord {
        scope: slow.scope.clone(),
        open_id,
        instance_id: opened.instance_id,
        boot_generation: boot.unwrap_or_default().boot_generation,
        identity: opened.identity,
        key: "queued.txt".to_string(),
        kind: HandleKind::File,
        access_key: mounts.keys.access_key_id.clone(),
        write: true,
        delete_on_close: false,
        delete_pending: false,
        disposition_owner: None,
        version_id: None,
        owner_user: user,
        auth: AuthContext::new(user, mounts.seed.realm_id),
        group_id: opened.grant.bucket.group_id,
        sealed_checkpoint: None,
        prior_publish: None,
        attempts: 0,
        next_at_ms: 0,
        generation: 0,
        lease_until_ms: 0,
    };
    let key = VfsKey::PendingClose(slow.scope.clone(), open_id).to_bytes()?;
    write_value(storage, NFS_STATE_KEYSPACE, key, queued.to_bytes()?).await;

    mounts.put("doomed.txt", b"goes away").await?;
    let doomed = slow.smb_open("doomed.txt", Disposition::Open).await?;
    smb.set_disposition(scope, doomed, true).await?;
    let opening = slow.smb_open("doomed.txt", Disposition::Open);
    drop_publishing(context, opening).await?;
    wait_until("the queued save ends", WAIT_CAP, || async {
        let saved = mounts.get("queued.txt").await;
        saved.is_ok_and(|saved| saved == b"EDIT! version") && slow.settled().await
    })
    .await
}

pub(super) async fn set_group_quota(mounts: &Mounts, quota_bytes: Option<u64>) -> TestResult<()> {
    let quota = RealmQuotaConfig {
        default_quota_bytes: None,
        grace_factor_percent: 100,
        warn_threshold_percent: 85,
        group_overrides: vec![RealmQuotaOverride {
            group_id: mounts.group_id.clone(),
            quota_bytes,
            grace_factor_percent: quota_bytes.map(|_| 100),
            count_replicas: None,
        }],
        groups_per_user: Some(3),
        group_cap_overrides: Vec::new(),
        devices_per_user: None,
        device_request_rate: None,
        device_concurrent_pulls: None,
        count_replicas: false,
    };
    let route = format!("{}/api/v1/system/realm/quota", mounts.seed.base_url);
    let request = reqwest::Client::new()
        .put(route)
        .bearer_auth(&mounts.token)
        .json(&quota);
    answered(request, StatusCode::OK).await?;
    Ok(())
}

#[tokio::test]
async fn quota_close_survives() -> TestResult<()> {
    let mounts = Mounts::start(false, None).await?;
    let result = quota_close_steps(&mounts).await;
    mounts.shutdown().await;
    result
}

/// A full group quota refuses the last dirty SMB close with DiskFull while keeping the written
/// bytes in a durable checkpoint that publishes once quota is freed.
async fn quota_close_steps(mounts: &Mounts) -> TestResult<()> {
    let slow = SlowCopy::new(mounts).await?;
    let file = slow.create("draft.bin", b"saved").await?;
    set_group_quota(mounts, Some(1)).await?;
    let (smb, scope) = &slow.other;
    assert_eq!(smb.close(scope, file).await, Err(BackendError::DiskFull));
    let dir = mounts.seed.vfs_stage.as_ref().ok_or("no stage folder")?;
    let (context, report) = cold_start(mounts, dir).await?;
    assert!(report.corrupt.is_empty(), "{report:?}");
    let kept = checkpoints(dir)?
        .into_iter()
        .any(|(path, _)| std::fs::read(path).is_ok_and(|bytes| bytes == b"saved"));
    assert!(kept, "the full-quota close left no checkpoint");
    set_group_quota(mounts, None).await?;
    let serving = (mounts.seed.net.node_id(), mounts.seed.realm_id);
    let routing = node_routing(&context);
    wait_until("the queued close publishes", WAIT_CAP, || async {
        let now_ms = aruna_clock::unix_timestamp_millis();
        let drain =
            DrainClosesOperation::for_scope(slow.scope.clone(), now_ms, serving, routing.clone());
        let _ = drive(drain, &context).await;
        mounts.exists("draft.bin").await
    })
    .await?;
    assert_eq!(mounts.get("draft.bin").await?, b"saved");
    Ok(())
}

#[tokio::test]
async fn quota_edit_survives() -> TestResult<()> {
    let mounts = Mounts::start(false, None).await?;
    let result = quota_edit_steps(&mounts).await;
    mounts.shutdown().await;
    result
}

/// An SMB edit over an existing NFS checkpoint whose close hits full group quota seals the newer
/// bytes before rescheduling, so a restart before the retry is due keeps and publishes them.
async fn quota_edit_steps(mounts: &Mounts) -> TestResult<()> {
    let dir = mounts.seed.vfs_stage.as_ref().ok_or("no stage folder")?;
    mounts.put("shared.txt", b"first version").await?;
    let (_, mount) = mounts.bind_host(&HostKey::generate()?).await?;
    let context = mounts.seed.context.clone();
    let (nfs, caller, object, owner) =
        nfs_writer(mounts, context.clone(), &mount, Some(b"saved")).await?;
    set_group_quota(mounts, Some(1)).await?;
    assert_eq!(
        nfs.close(&caller, object, &owner).await,
        Err(NfsStat4::QuotaExceeded)
    );
    let (smb, scope) = mounts.smb_caller(context).await?;
    let handle = smb_edit(&smb, &scope, "shared.txt", (6, b"EDIT")).await?;
    assert_eq!(smb.close(&scope, handle).await, Err(BackendError::DiskFull));
    let (fresh, report) = cold_start(mounts, dir).await?;
    assert_eq!(
        (report.corrupt.is_empty(), report.restored),
        (true, 1),
        "{report:?}"
    );
    let kept = checkpoints(dir)?
        .into_iter()
        .any(|(path, _)| std::fs::read(path).is_ok_and(|bytes| bytes == b"saved EDITion"));
    assert!(kept, "the restart lost the newer quota-blocked edit");
    set_group_quota(mounts, None).await?;
    let serving = (mounts.seed.net.node_id(), mounts.seed.realm_id);
    let now_ms = aruna_clock::unix_timestamp_millis();
    let sweep = SweepVfsOperation::new(
        now_ms + 60 * 60 * 1000,
        None,
        Some(serving),
        node_routing(&fresh),
    );
    drive(sweep, &fresh).await?;
    assert_eq!(mounts.get("shared.txt").await?, b"saved EDITion");
    Ok(())
}

#[tokio::test]
async fn refused_close_survives() -> TestResult<()> {
    let mounts = Mounts::start(false, None).await?;
    let result: TestResult<_> = async {
        let slow = SlowCopy::new(&mounts).await?;
        let file = slow.create("draft.bin", b"saved").await?;
        mounts.revoke_key().await?;
        let (smb, scope) = &slow.other;
        let refused = smb.close(scope, file).await.is_err();
        let dir = mounts.seed.vfs_stage.as_ref().ok_or("no stage folder")?;
        let _ = cold_start(&mounts, dir).await?;
        let kept = checkpoints(dir)?
            .into_iter()
            .any(|(file, _)| std::fs::read(file).is_ok_and(|bytes| bytes == b"saved"));
        Ok((refused, kept))
    }
    .await;
    mounts.shutdown().await;
    assert_eq!(result?, (true, true));
    Ok(())
}
