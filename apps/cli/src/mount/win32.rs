//! Native Windows Cloud Files API (`cldapi.dll`) sync root bridge for Windows 10 and Windows 11.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

// The Cloud Files API is reachable only through FFI, so this module opts in to unsafe code and
// keeps a SAFETY comment on every site.
#![allow(unsafe_code)]
#![deny(clippy::undocumented_unsafe_blocks)]

use std::collections::{HashMap, HashSet};
use std::ffi::{OsString, c_void};
use std::io::{Read, Seek, SeekFrom, Write};
use std::mem::{offset_of, size_of, zeroed};
use std::os::windows::ffi::{OsStrExt, OsStringExt};
use std::os::windows::fs::OpenOptionsExt;
use std::os::windows::io::AsRawHandle;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, Weak};
use std::time::{Duration, SystemTime};

use tempfile::NamedTempFile;
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;
use windows::Win32::Foundation::{
    CloseHandle, ERROR_CLOUD_FILE_NOT_UNDER_SYNC_ROOT, ERROR_FILE_NOT_FOUND,
    ERROR_INSUFFICIENT_BUFFER, ERROR_IO_PENDING, ERROR_MORE_DATA, ERROR_NO_MORE_FILES,
    ERROR_NOT_A_CLOUD_FILE, ERROR_NOTIFY_ENUM_DIR, ERROR_OPERATION_ABORTED, ERROR_PATH_NOT_FOUND,
    GENERIC_READ, HANDLE, NTSTATUS, STATUS_BUFFER_TOO_SMALL, STATUS_CLOUD_FILE_METADATA_CORRUPT,
    STATUS_CLOUD_FILE_NOT_SUPPORTED, STATUS_CLOUD_FILE_NOT_UNDER_SYNC_ROOT,
    STATUS_CLOUD_FILE_READ_ONLY_VOLUME, STATUS_CLOUD_FILE_REQUEST_CANCELED,
    STATUS_CLOUD_FILE_UNSUCCESSFUL, STATUS_NOT_A_CLOUD_FILE, STATUS_SUCCESS, WAIT_EVENT,
    WAIT_OBJECT_0,
};
use windows::Win32::Storage::CloudFilters::{
    CF_CALLBACK_CLOSE_COMPLETION_FLAG_DELETED, CF_CALLBACK_DELETE_FLAG_IS_DIRECTORY,
    CF_CALLBACK_DELETE_FLAG_IS_UNDELETE, CF_CALLBACK_INFO, CF_CALLBACK_PARAMETERS,
    CF_CALLBACK_REGISTRATION, CF_CALLBACK_RENAME_FLAG_IS_DIRECTORY,
    CF_CALLBACK_RENAME_FLAG_TARGET_IN_SCOPE, CF_CALLBACK_TYPE_CANCEL_FETCH_DATA,
    CF_CALLBACK_TYPE_FETCH_DATA, CF_CALLBACK_TYPE_FETCH_PLACEHOLDERS, CF_CALLBACK_TYPE_NONE,
    CF_CALLBACK_TYPE_NOTIFY_DELETE, CF_CALLBACK_TYPE_NOTIFY_DELETE_COMPLETION,
    CF_CALLBACK_TYPE_NOTIFY_FILE_CLOSE_COMPLETION, CF_CALLBACK_TYPE_NOTIFY_RENAME,
    CF_CALLBACK_TYPE_NOTIFY_RENAME_COMPLETION, CF_CONNECT_FLAG_BLOCK_SELF_IMPLICIT_HYDRATION,
    CF_CONNECT_FLAG_REQUIRE_FULL_FILE_PATH, CF_CONNECTION_KEY, CF_CONVERT_FLAG_MARK_IN_SYNC,
    CF_CONVERT_FLAG_NONE, CF_CREATE_FLAG_NONE, CF_FS_METADATA, CF_HARDLINK_POLICY_NONE,
    CF_HYDRATION_POLICY, CF_HYDRATION_POLICY_MODIFIER_AUTO_DEHYDRATION_ALLOWED,
    CF_HYDRATION_POLICY_MODIFIER_STREAMING_ALLOWED, CF_HYDRATION_POLICY_PROGRESSIVE,
    CF_IN_SYNC_STATE_IN_SYNC, CF_INSYNC_POLICY_NONE, CF_OPERATION_ACK_DELETE_FLAG_NONE,
    CF_OPERATION_ACK_RENAME_FLAG_NONE, CF_OPERATION_INFO, CF_OPERATION_PARAMETERS,
    CF_OPERATION_PARAMETERS_0, CF_OPERATION_PARAMETERS_0_0, CF_OPERATION_PARAMETERS_0_4,
    CF_OPERATION_PARAMETERS_0_6, CF_OPERATION_PARAMETERS_0_7, CF_OPERATION_TRANSFER_DATA_FLAG_NONE,
    CF_OPERATION_TRANSFER_PLACEHOLDERS_FLAG_DISABLE_ON_DEMAND_POPULATION,
    CF_OPERATION_TRANSFER_PLACEHOLDERS_FLAG_NONE, CF_OPERATION_TYPE, CF_OPERATION_TYPE_ACK_DELETE,
    CF_OPERATION_TYPE_ACK_RENAME, CF_OPERATION_TYPE_TRANSFER_DATA,
    CF_OPERATION_TYPE_TRANSFER_PLACEHOLDERS, CF_PIN_STATE_PINNED,
    CF_PLACEHOLDER_CREATE_FLAG_MARK_IN_SYNC, CF_PLACEHOLDER_CREATE_INFO,
    CF_PLACEHOLDER_INFO_STANDARD, CF_PLACEHOLDER_MANAGEMENT_POLICY_DEFAULT,
    CF_PLACEHOLDER_STANDARD_INFO, CF_PLACEHOLDER_STATE_PARTIAL, CF_PLACEHOLDER_STATE_PLACEHOLDER,
    CF_POPULATION_POLICY, CF_POPULATION_POLICY_FULL, CF_POPULATION_POLICY_MODIFIER_NONE,
    CF_REGISTER_FLAG_MARK_IN_SYNC_ON_ROOT, CF_REGISTER_FLAG_UPDATE, CF_SYNC_POLICIES,
    CF_SYNC_REGISTRATION, CF_SYNC_ROOT_INFO_STANDARD, CF_SYNC_ROOT_STANDARD_INFO,
    CF_UPDATE_FLAG_DEHYDRATE, CF_UPDATE_FLAG_MARK_IN_SYNC, CF_UPDATE_FLAG_NONE,
    CF_UPDATE_FLAG_VERIFY_IN_SYNC, CfConnectSyncRoot, CfConvertToPlaceholder, CfCreatePlaceholders,
    CfDisconnectSyncRoot, CfExecute, CfGetPlaceholderInfo, CfGetPlaceholderStateFromAttributeTag,
    CfGetSyncRootInfoByPath, CfRegisterSyncRoot, CfReportProviderProgress, CfUnregisterSyncRoot,
    CfUpdatePlaceholder,
};
use windows::Win32::Storage::FileSystem::{
    BY_HANDLE_FILE_INFORMATION, CreateFileW, DELETE, FILE_ACTION_ADDED, FILE_ACTION_MODIFIED,
    FILE_ACTION_RENAMED_NEW_NAME, FILE_ATTRIBUTE_DIRECTORY, FILE_ATTRIBUTE_NORMAL,
    FILE_ATTRIBUTE_PINNED, FILE_ATTRIBUTE_READONLY, FILE_ATTRIBUTE_REPARSE_POINT, FILE_BASIC_INFO,
    FILE_DISPOSITION_INFO, FILE_FLAG_BACKUP_SEMANTICS, FILE_FLAG_OPEN_REPARSE_POINT,
    FILE_FLAG_OVERLAPPED, FILE_FLAGS_AND_ATTRIBUTES, FILE_LIST_DIRECTORY,
    FILE_NOTIFY_CHANGE_CREATION, FILE_NOTIFY_CHANGE_DIR_NAME, FILE_NOTIFY_CHANGE_FILE_NAME,
    FILE_NOTIFY_CHANGE_LAST_WRITE, FILE_NOTIFY_CHANGE_SIZE, FILE_READ_ATTRIBUTES,
    FILE_SHARE_DELETE, FILE_SHARE_NONE, FILE_SHARE_READ, FILE_SHARE_WRITE, FILE_WRITE_ATTRIBUTES,
    FIND_FIRST_EX_ON_DISK_ENTRIES_ONLY, FileDispositionInfo, FindClose, FindExInfoBasic,
    FindExSearchNameMatch, FindFirstFileExW, FindNextFileW, GetFileAttributesW,
    GetFileInformationByHandle, INVALID_FILE_ATTRIBUTES, OPEN_EXISTING, ReadDirectoryChangesW,
    SetFileAttributesW, SetFileInformationByHandle, WIN32_FIND_DATAW,
};
use windows::Win32::System::IO::{CancelIoEx, DeviceIoControl, GetOverlappedResult, OVERLAPPED};
use windows::Win32::System::Ioctl::FSCTL_READ_FILE_USN_DATA;
use windows::Win32::System::SystemInformation::OSVERSIONINFOW;
use windows::Win32::System::Threading::{
    CreateEventW, INFINITE, ResetEvent, SetEvent, WaitForMultipleObjects,
};
use windows::core::{GUID, HRESULT, PCWSTR, w};

use crate::error::CliError;
use crate::mount::cloud::CloudMountConfig;
use crate::mount::placeholder::{
    CloudEntry, FileIdentity, HYDRATION_CHUNK, MAX_IDENTITY_BYTES, PendingDelete, PendingRebind,
    PendingRefresh, PendingUpload, PreparedPlaceholder, RenamePhase, UploadPhase, binding_matches,
    cloud_root_id, delete_store_path, load_deletes, load_rebinds, load_refreshes, load_uploads,
    object_key, parse_notify, plan_chunks, prepare_placeholders, rebind_store_path, record_usn,
    refresh_stage_path, refresh_store_path, relative_to_root as relative_path, save_deletes,
    save_rebinds, save_refreshes, save_uploads, unix_to_filetime, upload_stage_path,
    upload_store_path, written_span,
};
use crate::mount::s3_store::{
    CloudBackend, CopyOutcome, DeleteMatch, DirState, ObjectHead, ObjectMeta, PutPrecondition,
    UploadOutcome,
};

/// Retry pause before re-attempting dirty local uploads after a transient error or concurrent edit.
const RETRY_DELAY: Duration = Duration::from_secs(2);
/// Periodic interval for remote directory refresh and fallback on-disk dirty file discovery.
const REMOTE_REFRESH_INTERVAL: Duration = Duration::from_secs(15);
/// Buffer size (64 KiB, 4-byte aligned) for `ReadDirectoryChangesW`.
const WATCH_BUFFER_WORDS: usize = 16 * 1024;
/// Maximum sync root identity bytes accepted by Windows Cloud Filter.
const MAX_ROOT_IDENTITY: usize = 64 * 1024;
/// Windows NTFS reparse tag for symbolic links.
const REPARSE_SYMLINK: u32 = 0xA000_000C;
/// Windows NTFS reparse tag for directory junction mount points.
const REPARSE_MOUNT: u32 = 0xA000_0003;
/// Poll interval while teardown waits for running callbacks to drop their state references.
const DRAIN_POLL: Duration = Duration::from_millis(50);
/// Longest teardown wait; a callback stuck past it keeps the state alive on its own reference.
const DRAIN_LIMIT: Duration = Duration::from_secs(30);

// SAFETY: the declaration matches the ntdll export `NTSTATUS RtlGetVersion(PRTL_OSVERSIONINFOW)`,
// which reads the size field of the struct it is given and writes only that struct.
#[link(name = "ntdll")]
unsafe extern "system" {
    fn RtlGetVersion(version: *mut OSVERSIONINFOW) -> NTSTATUS;
}

/// Queries the real Windows build number via `RtlGetVersion`, unaffected by app manifests.
pub fn windows_build() -> u32 {
    // SAFETY: OSVERSIONINFOW holds only integers and a u16 array, so all-zero bytes are valid.
    let mut info: OSVERSIONINFOW = unsafe { zeroed() };
    info.dwOSVersionInfoSize = size_of::<OSVERSIONINFOW>() as u32;
    // SAFETY: `info` is a live, writable OSVERSIONINFOW whose size field is set as required.
    let status = unsafe { RtlGetVersion(&mut info) };
    if status == STATUS_SUCCESS {
        info.dwBuildNumber
    } else {
        0
    }
}

/// Registers or reconnects a Windows Cloud Files sync root and serves callbacks until `shutdown`.
pub async fn run_sync_root(
    config: CloudMountConfig,
    shutdown: CancellationToken,
) -> Result<(), CliError> {
    if let Err(error) = std::fs::create_dir_all(&config.sync_root) {
        config.source.close().await;
        return Err(error.into());
    }
    let canonical_root = std::fs::canonicalize(&config.sync_root)
        .map(strip_verbatim)
        .unwrap_or_else(|_| config.sync_root.clone());
    let root_wide = encode_wide(canonical_root.as_os_str());
    let sync_root_id = cloud_root_id(&config.remote_id, &canonical_root);
    let already_registered = match probe_sync_root(&root_wide, &sync_root_id) {
        Ok(RootProbe::Owned) => true,
        Ok(RootProbe::Foreign) => {
            config.source.close().await;
            return Err(CliError::usage(format!(
                "directory {} is already registered to a different Cloud Files sync root",
                canonical_root.display()
            )));
        }
        Ok(RootProbe::Unregistered) => {
            match std::fs::read_dir(&canonical_root) {
                Ok(mut entries) => {
                    if entries.next().is_some() {
                        config.source.close().await;
                        return Err(CliError::usage(format!(
                            "Cloud Files sync root {} must be an empty directory",
                            canonical_root.display()
                        )));
                    }
                }
                Err(error) => {
                    config.source.close().await;
                    return Err(error.into());
                }
            }
            false
        }
        Err(error) => {
            config.source.close().await;
            return Err(error);
        }
    };

    if let Err(error) = std::fs::create_dir_all(&config.state_dir) {
        config.source.close().await;
        return Err(error.into());
    }
    let rebind_path = rebind_store_path(&config.state_dir, &sync_root_id);
    let delete_path = delete_store_path(&config.state_dir, &sync_root_id);
    let upload_path = upload_store_path(&config.state_dir, &sync_root_id);
    let refresh_path = refresh_store_path(&config.state_dir, &sync_root_id);
    let initial_rebinds = if already_registered {
        match load_rebinds(&rebind_path) {
            Ok(rebinds) => rebinds,
            Err(error) => {
                config.source.close().await;
                return Err(error);
            }
        }
    } else {
        if let Err(error) = save_rebinds(&rebind_path, &HashMap::new()) {
            config.source.close().await;
            return Err(error);
        }
        HashMap::new()
    };
    let initial_deletes = if already_registered {
        match load_deletes(&delete_path) {
            Ok(deletes) => deletes,
            Err(error) => {
                config.source.close().await;
                return Err(error);
            }
        }
    } else {
        if let Err(error) = save_deletes(&delete_path, &HashMap::new()) {
            config.source.close().await;
            return Err(error);
        }
        HashMap::new()
    };
    let initial_uploads = if already_registered {
        match load_uploads(&upload_path) {
            Ok(uploads) => uploads,
            Err(error) => {
                config.source.close().await;
                return Err(error);
            }
        }
    } else {
        if let Err(error) = save_uploads(&upload_path, &HashMap::new()) {
            config.source.close().await;
            return Err(error);
        }
        HashMap::new()
    };
    let initial_refreshes = if already_registered {
        match load_refreshes(&refresh_path) {
            Ok(refreshes) => refreshes,
            Err(error) => {
                config.source.close().await;
                return Err(error);
            }
        }
    } else {
        if let Err(error) = save_refreshes(&refresh_path, &HashMap::new()) {
            config.source.close().await;
            return Err(error);
        }
        HashMap::new()
    };

    let version_wide = encode_wide(env!("CARGO_PKG_VERSION").as_ref());
    let display_wide = encode_wide(config.display_name.as_ref());
    let root_identity = match (FileIdentity {
        is_dir: true,
        key: config.prefix.clone(),
        etag: None,
    })
    .encode()
    {
        Ok(identity) => identity,
        Err(error) => {
            config.source.close().await;
            return Err(error);
        }
    };
    let provider_id = provider_guid(&config.remote_id, &canonical_root);

    let registration = CF_SYNC_REGISTRATION {
        StructSize: size_of::<CF_SYNC_REGISTRATION>() as u32,
        ProviderName: if display_wide.len() > 1 {
            PCWSTR(display_wide.as_ptr())
        } else {
            w!("Aruna")
        },
        ProviderVersion: PCWSTR(version_wide.as_ptr()),
        SyncRootIdentity: sync_root_id.as_ptr().cast(),
        SyncRootIdentityLength: sync_root_id.len() as u32,
        FileIdentity: root_identity.as_ptr().cast(),
        FileIdentityLength: root_identity.len() as u32,
        ProviderId: provider_id,
    };

    let policies = CF_SYNC_POLICIES {
        StructSize: size_of::<CF_SYNC_POLICIES>() as u32,
        Hydration: CF_HYDRATION_POLICY {
            Primary: CF_HYDRATION_POLICY_PROGRESSIVE,
            Modifier: CF_HYDRATION_POLICY_MODIFIER_STREAMING_ALLOWED
                | CF_HYDRATION_POLICY_MODIFIER_AUTO_DEHYDRATION_ALLOWED,
        },
        Population: CF_POPULATION_POLICY {
            Primary: CF_POPULATION_POLICY_FULL,
            Modifier: CF_POPULATION_POLICY_MODIFIER_NONE,
        },
        InSync: CF_INSYNC_POLICY_NONE,
        HardLink: CF_HARDLINK_POLICY_NONE,
        PlaceholderManagement: CF_PLACEHOLDER_MANAGEMENT_POLICY_DEFAULT,
    };

    let register_flags = if already_registered {
        CF_REGISTER_FLAG_UPDATE | CF_REGISTER_FLAG_MARK_IN_SYNC_ON_ROOT
    } else {
        CF_REGISTER_FLAG_MARK_IN_SYNC_ON_ROOT
    };
    // SAFETY: `root_wide`, `registration`, `policies` and the strings and identities they point
    // to are locals that outlive this synchronous call.
    let register_result = unsafe {
        CfRegisterSyncRoot(
            PCWSTR(root_wide.as_ptr()),
            &registration,
            &policies,
            register_flags,
        )
    };
    if let Err(error) = register_result {
        config.source.close().await;
        return Err(CliError::Io(std::io::Error::other(format!(
            "CfRegisterSyncRoot failed for {}: {error}",
            canonical_root.display()
        ))));
    }

    let (retry_sender, mut retry_receiver) = mpsc::unbounded_channel();
    let mut initial_dirs = HashSet::new();
    initial_dirs.insert(canonical_root.clone());
    let state = Arc::new(ProviderState {
        backend: CloudBackend::new(
            config.source,
            config.bucket,
            config.prefix,
            config.read_only,
        ),
        runtime: tokio::runtime::Handle::current(),
        sync_root: canonical_root.clone(),
        state_dir: config.state_dir.clone(),
        root_id: sync_root_id,
        rebind_path,
        delete_path,
        upload_path,
        refresh_path,
        cancelled: Mutex::new(HashSet::new()),
        pending_renames: Mutex::new(initial_rebinds),
        pending_deletes: Mutex::new(initial_deletes),
        pending_uploads: Mutex::new(initial_uploads),
        pending_refreshes: Mutex::new(initial_refreshes),
        populated_dirs: Mutex::new(initial_dirs),
        internal_deletes: Mutex::new(HashSet::new()),
        path_locks: Mutex::new(HashMap::new()),
        retry_sender,
    });

    let callbacks = [
        CF_CALLBACK_REGISTRATION {
            Type: CF_CALLBACK_TYPE_FETCH_PLACEHOLDERS,
            Callback: Some(on_fetch_placeholders),
        },
        CF_CALLBACK_REGISTRATION {
            Type: CF_CALLBACK_TYPE_FETCH_DATA,
            Callback: Some(on_fetch_data),
        },
        CF_CALLBACK_REGISTRATION {
            Type: CF_CALLBACK_TYPE_CANCEL_FETCH_DATA,
            Callback: Some(on_cancel_fetch),
        },
        CF_CALLBACK_REGISTRATION {
            Type: CF_CALLBACK_TYPE_NOTIFY_DELETE,
            Callback: Some(on_notify_delete),
        },
        CF_CALLBACK_REGISTRATION {
            Type: CF_CALLBACK_TYPE_NOTIFY_DELETE_COMPLETION,
            Callback: Some(on_delete_complete),
        },
        CF_CALLBACK_REGISTRATION {
            Type: CF_CALLBACK_TYPE_NOTIFY_RENAME,
            Callback: Some(on_notify_rename),
        },
        CF_CALLBACK_REGISTRATION {
            Type: CF_CALLBACK_TYPE_NOTIFY_RENAME_COMPLETION,
            Callback: Some(on_rename_complete),
        },
        CF_CALLBACK_REGISTRATION {
            Type: CF_CALLBACK_TYPE_NOTIFY_FILE_CLOSE_COMPLETION,
            Callback: Some(on_close_file),
        },
        CF_CALLBACK_REGISTRATION {
            Type: CF_CALLBACK_TYPE_NONE,
            Callback: None,
        },
    ];

    let gate = CallbackGate::open(&state);
    // SAFETY: `root_wide` and the callback table, which ends with a NONE entry, outlive the call;
    // the context is the leaked `gate`, which is never freed.
    let connection = unsafe {
        CfConnectSyncRoot(
            PCWSTR(root_wide.as_ptr()),
            callbacks.as_ptr(),
            Some(std::ptr::from_ref(gate).cast::<c_void>()),
            CF_CONNECT_FLAG_REQUIRE_FULL_FILE_PATH | CF_CONNECT_FLAG_BLOCK_SELF_IMPLICIT_HYDRATION,
        )
    };
    let connection = match connection {
        Ok(key) => key,
        Err(error) => {
            // Without a connection no callback runs, so the gate releases the state here once.
            gate.close();
            if !already_registered {
                // SAFETY: `root_wide` is a NUL-terminated path that outlives the call,
                // and this run registered the root.
                unsafe {
                    let _ = CfUnregisterSyncRoot(PCWSTR(root_wide.as_ptr()));
                }
            }
            if let Ok(inner) = Arc::try_unwrap(state) {
                inner.backend.close().await;
            }
            return Err(CliError::Io(std::io::Error::other(format!(
                "CfConnectSyncRoot failed for {}: {error}",
                canonical_root.display()
            ))));
        }
    };

    let guard = SyncRootGuard {
        connection: Some(connection),
        gate,
    };
    if already_registered {
        replay_pending_refreshes(&state).await;
        replay_pending_rebinds(&state).await;
        replay_pending_deletes(&state).await;
        reconcile_readonly_tree(&canonical_root, state.backend.is_read_only());
        let (dirty, dirs, _) = scan_dirty_files(&canonical_root);
        record_populated_dirs(&state, dirs);
        if !state.backend.is_read_only() {
            for path in pending_upload_paths(&state) {
                let _ = state.retry_sender.send(path);
            }
            for path in dirty {
                let _ = state.retry_sender.send(path);
            }
        }
    }

    let watcher = if state.backend.is_read_only() {
        None
    } else {
        start_dir_watcher(canonical_root.clone(), state.retry_sender.clone())
    };

    let mut pending = run_retry_loop(Arc::clone(&state), &mut retry_receiver, shutdown).await;

    if let Some(watcher) = watcher {
        watcher.stop();
    }
    // Disconnect explicitly before final drain so failed disconnects never free callback context.
    guard.disconnect()?;
    replay_pending_refreshes(&state).await;
    while let Ok(path) = retry_receiver.try_recv() {
        pending.insert(path);
    }
    pending.extend(pending_rebind_paths(&state));
    pending.extend(pending_delete_paths(&state));
    pending.extend(pending_upload_paths(&state));
    let scan_failed = if state.backend.is_read_only() {
        false
    } else {
        let (scanned, _, failed) = scan_dirty_files(&canonical_root);
        pending.extend(scanned);
        failed
    };
    let unsynced = flush_pending(&state, pending).await;
    let (still_dirty, _, verify_failed) = if state.backend.is_read_only() {
        (HashSet::new(), Vec::new(), false)
    } else {
        scan_dirty_files(&canonical_root)
    };
    let pending_rebinds = pending_rebind_count(&state);
    let pending_deletes = pending_delete_count(&state);
    let pending_uploads = pending_upload_count(&state);
    let pending_refreshes = pending_refresh_count(&state);
    drain_callbacks(&state).await;
    if let Ok(inner) = Arc::try_unwrap(state) {
        inner.backend.close().await;
    }
    let mut dirty_total = unsynced;
    dirty_total.extend(still_dirty);
    if !dirty_total.is_empty()
        || scan_failed
        || verify_failed
        || pending_rebinds > 0
        || pending_deletes > 0
        || pending_uploads > 0
        || pending_refreshes > 0
    {
        return Err(CliError::Io(std::io::Error::other(format!(
            "Cloud Files disconnected with {} unsynced file(s), {} pending upload handoff(s), {} pending refresh(es), {} pending rename rebind(s) and {} pending delete(s); remount {} to finish syncing",
            dirty_total.len(),
            pending_uploads,
            pending_refreshes,
            pending_rebinds,
            pending_deletes,
            canonical_root.display()
        ))));
    }
    Ok(())
}

enum RootProbe {
    Owned,
    Foreign,
    Unregistered,
}

enum PlaceholderKind {
    InSync(Option<FileIdentity>),
    Dirty(Option<FileIdentity>),
    Regular,
    Missing,
}

enum RebindState {
    Done { dirty: Option<PathBuf> },
    Retry,
}

struct ProviderState {
    backend: CloudBackend,
    runtime: tokio::runtime::Handle,
    sync_root: PathBuf,
    state_dir: PathBuf,
    root_id: Vec<u8>,
    rebind_path: PathBuf,
    delete_path: PathBuf,
    upload_path: PathBuf,
    refresh_path: PathBuf,
    cancelled: Mutex<HashSet<i64>>,
    pending_renames: Mutex<HashMap<String, PendingRebind>>,
    pending_deletes: Mutex<HashMap<String, PendingDelete>>,
    pending_uploads: Mutex<HashMap<String, PendingUpload>>,
    pending_refreshes: Mutex<HashMap<String, PendingRefresh>>,
    populated_dirs: Mutex<HashSet<PathBuf>>,
    internal_deletes: Mutex<HashSet<i64>>,
    path_locks: Mutex<HashMap<String, Weak<tokio::sync::Mutex<()>>>>,
    retry_sender: mpsc::UnboundedSender<PathBuf>,
}

struct WritableAttrGuard {
    wide: Vec<u16>,
    restore_readonly: bool,
    target_readonly: Option<bool>,
}

impl WritableAttrGuard {
    fn clear_readonly(path: &Path) -> Self {
        let wide = encode_wide(path.as_os_str());
        // SAFETY: `wide` is a NUL-terminated UTF-16 path that lives until the call returns.
        let attrs = unsafe { GetFileAttributesW(PCWSTR(wide.as_ptr())) };
        let had_readonly =
            attrs != INVALID_FILE_ATTRIBUTES && (attrs & FILE_ATTRIBUTE_READONLY.0) != 0;
        if had_readonly {
            let cleared = attrs & !FILE_ATTRIBUTE_READONLY.0;
            // SAFETY: `wide` is a NUL-terminated UTF-16 path that lives until the call returns.
            let _ = unsafe {
                SetFileAttributesW(PCWSTR(wide.as_ptr()), FILE_FLAGS_AND_ATTRIBUTES(cleared))
            };
        }
        Self {
            wide,
            restore_readonly: had_readonly,
            target_readonly: None,
        }
    }

    fn for_update(path: &Path, read_only: bool) -> Self {
        let mut guard = Self::clear_readonly(path);
        guard.target_readonly = Some(read_only);
        guard
    }

    fn commit(mut self) {
        self.restore_readonly = false;
        if let Some(read_only) = self.target_readonly.take() {
            set_readonly_wide(&self.wide, read_only);
        }
    }
}

impl Drop for WritableAttrGuard {
    fn drop(&mut self) {
        if !self.restore_readonly {
            return;
        }
        set_readonly_wide(&self.wide, true);
    }
}

struct DiskChild {
    path: PathBuf,
    is_dir: bool,
    populated_dir: bool,
    is_regular_dir: bool,
}

struct DiskListing {
    children: Vec<DiskChild>,
    has_links: bool,
}

struct InternalDeleteGuard<'a> {
    state: &'a ProviderState,
    file_id: i64,
}

impl<'a> InternalDeleteGuard<'a> {
    fn new(state: &'a ProviderState, file_id: i64) -> Self {
        state
            .internal_deletes
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .insert(file_id);
        Self { state, file_id }
    }
}

impl Drop for InternalDeleteGuard<'_> {
    fn drop(&mut self) {
        self.state
            .internal_deletes
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .remove(&self.file_id);
    }
}

struct DirWatcher {
    raw_handle: isize,
    stop_event: isize,
    io_event: isize,
    thread: Option<std::thread::JoinHandle<()>>,
}

impl DirWatcher {
    fn stop(mut self) {
        self.shutdown_inner();
    }

    fn shutdown_inner(&mut self) {
        if self.stop_event != 0 {
            // SAFETY: the watcher owns `stop_event`, which stays open until the close loop below.
            unsafe {
                let _ = SetEvent(HANDLE(self.stop_event as *mut c_void));
            }
        }
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
        for slot in [
            &mut self.raw_handle,
            &mut self.io_event,
            &mut self.stop_event,
        ] {
            if *slot != 0 {
                let handle = HANDLE(*slot as *mut c_void);
                *slot = 0;
                // SAFETY: the thread has joined and the slot is zeroed first,
                // so each owned handle is closed exactly once.
                unsafe {
                    let _ = CloseHandle(handle);
                }
            }
        }
    }
}

impl Drop for DirWatcher {
    fn drop(&mut self) {
        self.shutdown_inner();
    }
}

/// The callback context. It is leaked because Microsoft does not document that running callbacks
/// have returned when `CfDisconnectSyncRoot` returns, so a late one must never read freed memory.
struct CallbackGate {
    state: Mutex<Option<Arc<ProviderState>>>,
}

impl CallbackGate {
    fn open(state: &Arc<ProviderState>) -> &'static Self {
        Box::leak(Box::new(Self {
            state: Mutex::new(Some(Arc::clone(state))),
        }))
    }

    /// A strong reference that one callback holds until it returns; `None` once the gate closed.
    fn enter(&self) -> Option<Arc<ProviderState>> {
        self.state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone()
    }

    /// Stops handing out the state; callbacks that hold a reference keep it until they return.
    fn close(&self) {
        let _ = self
            .state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .take();
    }
}

// Cloud Files threads reach the gate through a raw pointer, so the compiler checks sharing here.
const _: fn() = || {
    fn shared<T: Send + Sync>() {}
    shared::<CallbackGate>();
};

struct SyncRootGuard {
    connection: Option<CF_CONNECTION_KEY>,
    gate: &'static CallbackGate,
}

impl SyncRootGuard {
    /// Disconnects callbacks explicitly and closes the gate only if disconnect succeeds.
    fn disconnect(mut self) -> Result<(), CliError> {
        let Some(connection) = self.connection.take() else {
            return Ok(());
        };
        // SAFETY: `take` ensures one disconnect of the key that CfConnectSyncRoot returned.
        let result = unsafe { CfDisconnectSyncRoot(connection) };
        match result {
            Ok(()) => {
                self.gate.close();
                Ok(())
            }
            // The gate stays open: a connection that failed to close may still deliver callbacks.
            Err(error) => Err(CliError::Io(std::io::Error::other(format!(
                "CfDisconnectSyncRoot failed: {error}"
            )))),
        }
    }
}

impl Drop for SyncRootGuard {
    fn drop(&mut self) {
        if let Some(connection) = self.connection.take() {
            // SAFETY: `take` ensures one disconnect of the key that CfConnectSyncRoot returned.
            if unsafe { CfDisconnectSyncRoot(connection) }.is_ok() {
                self.gate.close();
            }
        }
    }
}

struct HandleGuard(HANDLE);

impl Drop for HandleGuard {
    fn drop(&mut self) {
        // SAFETY: the guard owns this open handle and drops once, so the handle is closed once.
        unsafe {
            let _ = CloseHandle(self.0);
        }
    }
}

struct LocalSnapshot {
    file_id: i64,
    usn: i64,
    size: u64,
    modified: Option<SystemTime>,
    md5_etag: String,
}

enum StageApply {
    Applied,
    Untouched,
    Interrupted,
}

enum RefreshStep {
    Done,
    NeedsStage,
}

struct FindGuard(HANDLE);

impl Drop for FindGuard {
    fn drop(&mut self) {
        // SAFETY: the guard owns this FindFirstFileExW search handle and closes it once on drop.
        unsafe {
            let _ = FindClose(self.0);
        }
    }
}

enum InFlightCheck {
    Continue(Option<String>),
    Synced,
    Retry,
}

struct InFlightSpec<'a> {
    entry_key: &'a str,
    local_path: &'a Path,
    key: &'a str,
    file_id: i64,
    base_etag: Option<&'a str>,
    expected_etag: &'a str,
    size: u64,
    stage_path: Option<&'a Path>,
}

enum AckKind {
    Delete,
    Rename,
}

/// A request callback that Cloud Files waits for until the provider answers it.
#[derive(Clone, Copy)]
enum Request {
    Placeholders,
    Data,
    Delete,
    Rename,
}

/// Output storage for `FSCTL_READ_FILE_USN_DATA`, aligned like the `USN_RECORD_V2` it receives.
#[repr(C, align(8))]
struct UsnBuffer([u8; 1024]);

async fn run_retry_loop(
    state: Arc<ProviderState>,
    receiver: &mut mpsc::UnboundedReceiver<PathBuf>,
    shutdown: CancellationToken,
) -> HashSet<PathBuf> {
    let mut pending: HashSet<PathBuf> = HashSet::new();
    let mut refresh = tokio::time::interval(REMOTE_REFRESH_INTERVAL);
    refresh.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    refresh.tick().await;
    loop {
        if pending.is_empty() {
            tokio::select! {
                _ = shutdown.cancelled() => break,
                item = receiver.recv() => match item {
                    Some(path) => {
                        pending.insert(path);
                    }
                    None => break,
                },
                _ = refresh.tick() => {
                    run_periodic_sync(&state, &mut pending).await;
                    if pending.is_empty() {
                        continue;
                    }
                }
            }
        }
        tokio::select! {
            _ = shutdown.cancelled() => break,
            _ = tokio::time::sleep(RETRY_DELAY) => {}
            _ = refresh.tick() => {
                run_periodic_sync(&state, &mut pending).await;
            }
        }
        while let Ok(path) = receiver.try_recv() {
            pending.insert(path);
        }
        pending = flush_pending(&state, pending).await;
    }
    while let Ok(path) = receiver.try_recv() {
        pending.insert(path);
    }
    flush_pending(&state, pending).await
}

async fn run_periodic_sync(state: &ProviderState, pending: &mut HashSet<PathBuf>) {
    replay_pending_refreshes(state).await;
    pending.extend(pending_rebind_paths(state));
    pending.extend(pending_delete_paths(state));
    pending.extend(pending_upload_paths(state));
    if !state.backend.is_read_only() {
        let (dirty, dirs, _) = scan_dirty_files(&state.sync_root);
        record_populated_dirs(state, dirs);
        pending.extend(dirty);
    }
    refresh_populated_dirs(state).await;
}

/// Waits until callbacks that entered before the gate closed drop their state references, so the
/// backend can be closed; a callback stuck past `DRAIN_LIMIT` keeps the state alive itself.
async fn drain_callbacks(state: &Arc<ProviderState>) {
    let drained = async {
        while Arc::strong_count(state) > 1 {
            tokio::time::sleep(DRAIN_POLL).await;
        }
    };
    if tokio::time::timeout(DRAIN_LIMIT, drained).await.is_err() {
        eprintln!(
            "warning: Cloud Files callbacks still ran after {} s; the node S3 session stays open \
             until it expires",
            DRAIN_LIMIT.as_secs()
        );
    }
}

fn start_dir_watcher(root: PathBuf, sender: mpsc::UnboundedSender<PathBuf>) -> Option<DirWatcher> {
    let wide = encode_wide(root.as_os_str());
    // SAFETY: `wide` is a NUL-terminated path that outlives the call, and the result is checked.
    let handle = match unsafe {
        CreateFileW(
            PCWSTR(wide.as_ptr()),
            FILE_LIST_DIRECTORY.0,
            FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_SHARE_DELETE,
            None,
            OPEN_EXISTING,
            FILE_FLAG_BACKUP_SEMANTICS | FILE_FLAG_OVERLAPPED,
            None,
        )
    } {
        Ok(handle) => handle,
        Err(error) => {
            eprintln!(
                "warning: Cloud Files directory watcher unavailable for {}: {error}",
                root.display()
            );
            return None;
        }
    };
    // SAFETY: the API accepts null security attributes and a null name; the result is checked.
    let stop_event = match unsafe { CreateEventW(None, true, false, PCWSTR::null()) } {
        Ok(event) => event,
        Err(error) => {
            eprintln!("warning: Cloud Files watcher stop event failed: {error}");
            // SAFETY: `handle` was opened above and is owned only here, so it is closed once.
            unsafe {
                let _ = CloseHandle(handle);
            }
            return None;
        }
    };
    // SAFETY: the API accepts null security attributes and a null name; the result is checked.
    let io_event = match unsafe { CreateEventW(None, true, false, PCWSTR::null()) } {
        Ok(event) => event,
        Err(error) => {
            eprintln!("warning: Cloud Files watcher I/O event failed: {error}");
            // SAFETY: both handles were opened above and are owned only here, so each closes once.
            unsafe {
                let _ = CloseHandle(stop_event);
                let _ = CloseHandle(handle);
            }
            return None;
        }
    };
    let raw_handle = handle.0 as isize;
    let raw_stop = stop_event.0 as isize;
    let raw_io = io_event.0 as isize;
    let thread = std::thread::Builder::new()
        .name("aruna-cloud-watch".to_string())
        .spawn(move || watch_dir_loop(raw_handle, raw_stop, raw_io, root, sender));
    match thread {
        Ok(thread) => Some(DirWatcher {
            raw_handle,
            stop_event: raw_stop,
            io_event: raw_io,
            thread: Some(thread),
        }),
        Err(error) => {
            eprintln!("warning: failed to spawn Cloud Files directory watcher: {error}");
            // SAFETY: the spawn failed, so no thread holds these handles and each closes once here.
            unsafe {
                let _ = CloseHandle(io_event);
                let _ = CloseHandle(stop_event);
                let _ = CloseHandle(handle);
            }
            None
        }
    }
}

fn watch_dir_loop(
    raw_handle: isize,
    raw_stop: isize,
    raw_io: isize,
    root: PathBuf,
    sender: mpsc::UnboundedSender<PathBuf>,
) {
    let handle = HANDLE(raw_handle as *mut c_void);
    let stop_event = HANDLE(raw_stop as *mut c_void);
    let io_event = HANDLE(raw_io as *mut c_void);
    let wait_handles = [stop_event, io_event];
    let filter = FILE_NOTIFY_CHANGE_FILE_NAME
        | FILE_NOTIFY_CHANGE_DIR_NAME
        | FILE_NOTIFY_CHANGE_LAST_WRITE
        | FILE_NOTIFY_CHANGE_SIZE
        | FILE_NOTIFY_CHANGE_CREATION;
    let mut buffer = vec![0u32; WATCH_BUFFER_WORDS];
    loop {
        // SAFETY: `DirWatcher` closes these handles only after this thread has joined.
        if unsafe { WaitForMultipleObjects(&[stop_event], false, 0) } == WAIT_OBJECT_0 {
            break;
        }
        // SAFETY: `DirWatcher` closes these handles only after this thread has joined.
        let _ = unsafe { ResetEvent(io_event) };
        // SAFETY: OVERLAPPED holds integers, a union and a handle; zero is a valid value of each.
        let mut overlapped: OVERLAPPED = unsafe { zeroed() };
        overlapped.hEvent = io_event;
        // SAFETY: `buffer` and `overlapped` outlive the request: each path below waits for it to
        // complete, or cancels it and waits, before they are reused or dropped.
        let submit = unsafe {
            ReadDirectoryChangesW(
                handle,
                buffer.as_mut_ptr().cast(),
                (buffer.len() * size_of::<u32>()) as u32,
                true,
                filter,
                None,
                Some(&mut overlapped),
                None,
            )
        };
        if let Err(error) = submit {
            let code = error.code();
            if code != ERROR_IO_PENDING.to_hresult() {
                if code == ERROR_OPERATION_ABORTED.to_hresult() {
                    break;
                }
                if code == ERROR_NOTIFY_ENUM_DIR.to_hresult() {
                    let (dirty, _, _) = scan_dirty_files(&root);
                    for path in dirty {
                        let _ = sender.send(path);
                    }
                    continue;
                }
                eprintln!("warning: Cloud Files directory watch error: {error}");
                // SAFETY: `DirWatcher` closes `stop_event` only after this thread joins.
                if unsafe { WaitForMultipleObjects(&[stop_event], false, 500) } == WAIT_OBJECT_0 {
                    break;
                }
                continue;
            }
        }
        // SAFETY: `DirWatcher` closes these handles only after this thread has joined.
        let wait = unsafe { WaitForMultipleObjects(&wait_handles, false, INFINITE) };
        if wait == WAIT_OBJECT_0 {
            let mut drained = 0u32;
            // SAFETY: waiting on the cancelled request keeps `buffer` and
            // `overlapped` alive until the kernel stops using them.
            unsafe {
                let _ = CancelIoEx(handle, Some(&overlapped));
                let _ = GetOverlappedResult(handle, &overlapped, &mut drained, true);
            }
            break;
        }
        if wait != WAIT_EVENT(WAIT_OBJECT_0.0 + 1) {
            let mut drained = 0u32;
            // SAFETY: waiting on the cancelled request keeps `buffer` and
            // `overlapped` alive until the kernel stops using them.
            unsafe {
                let _ = CancelIoEx(handle, Some(&overlapped));
                let _ = GetOverlappedResult(handle, &overlapped, &mut drained, true);
            }
            break;
        }
        let mut returned = 0u32;
        // SAFETY: the event fired, so the request on `overlapped` is done and its result is ready.
        let completed = unsafe { GetOverlappedResult(handle, &overlapped, &mut returned, false) };
        match completed {
            Ok(()) => {
                if returned == 0 {
                    let (dirty, _, _) = scan_dirty_files(&root);
                    for path in dirty {
                        let _ = sender.send(path);
                    }
                    continue;
                }
                let byte_len = (returned as usize).min(buffer.len() * size_of::<u32>());
                // SAFETY: `byte_len` is clamped to the byte size of `buffer`,
                // which the completed read filled.
                let bytes =
                    unsafe { std::slice::from_raw_parts(buffer.as_ptr().cast::<u8>(), byte_len) };
                for path in parse_dir_events(&root, bytes) {
                    let _ = sender.send(path);
                }
            }
            Err(error) => {
                let code = error.code();
                if code == ERROR_OPERATION_ABORTED.to_hresult() {
                    break;
                }
                if code == ERROR_NOTIFY_ENUM_DIR.to_hresult() {
                    let (dirty, _, _) = scan_dirty_files(&root);
                    for path in dirty {
                        let _ = sender.send(path);
                    }
                    continue;
                }
                eprintln!("warning: Cloud Files directory watch completion error: {error}");
                // SAFETY: `DirWatcher` closes `stop_event` only after this thread joins.
                if unsafe { WaitForMultipleObjects(&[stop_event], false, 500) } == WAIT_OBJECT_0 {
                    break;
                }
            }
        }
    }
}

fn parse_dir_events(root: &Path, bytes: &[u8]) -> Vec<PathBuf> {
    let changed = [
        FILE_ACTION_ADDED,
        FILE_ACTION_MODIFIED,
        FILE_ACTION_RENAMED_NEW_NAME,
    ];
    parse_notify(bytes)
        .into_iter()
        .filter(|event| changed.iter().any(|action| action.0 == event.action))
        .map(|event| root.join(OsString::from_wide(&event.name)))
        .collect()
}

fn record_populated_dirs(state: &ProviderState, dirs: impl IntoIterator<Item = PathBuf>) {
    let mut populated = state
        .populated_dirs
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    populated.extend(dirs);
}

fn record_regular_ancestors(state: &ProviderState, local_path: &Path) {
    let mut ancestors = Vec::new();
    let mut cur = local_path.parent();
    while let Some(dir) = cur {
        if dir == state.sync_root {
            break;
        }
        if relative_to_root(&state.sync_root, dir).is_none() {
            break;
        }
        ancestors.push(dir.to_path_buf());
        cur = dir.parent();
    }
    if !ancestors.is_empty() {
        record_populated_dirs(state, ancestors);
    }
}

async fn refresh_populated_dirs(state: &ProviderState) {
    let mut visited: HashSet<PathBuf> = HashSet::new();
    loop {
        let pending_dirs: Vec<PathBuf> = state
            .populated_dirs
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .iter()
            .filter(|dir| !visited.contains(*dir))
            .cloned()
            .collect();
        if pending_dirs.is_empty() {
            break;
        }
        for dir in pending_dirs {
            visited.insert(dir.clone());
            if !dir.is_dir() {
                if dir != state.sync_root {
                    state
                        .populated_dirs
                        .lock()
                        .unwrap_or_else(|poisoned| poisoned.into_inner())
                        .remove(&dir);
                }
                continue;
            }
            refresh_one_dir(state, &dir).await;
        }
    }
}

async fn refresh_one_dir(state: &ProviderState, dir: &Path) {
    let Some(relative_folder) = relative_to_root(&state.sync_root, dir) else {
        return;
    };
    let entries = match state.backend.list_dir(&relative_folder).await {
        Ok(entries) => entries,
        Err(_) => return,
    };
    let prepared = prepare_placeholders(entries, "*");
    let local_listing = match enumerate_on_disk(dir) {
        Ok(listing) => listing,
        Err(_) => return,
    };
    let mut local_map: HashMap<String, DiskChild> = HashMap::new();
    for child in local_listing.children {
        if let Some(name) = child.path.file_name().and_then(|n| n.to_str()) {
            local_map.insert(name.to_lowercase(), child);
        }
    }
    let mut remote_names: HashSet<String> = HashSet::with_capacity(prepared.len());
    let dir_wide = encode_wide(dir.as_os_str());
    for item in &prepared {
        let lower = item.entry.name.to_lowercase();
        remote_names.insert(lower.clone());
        let child_path = dir.join(&item.entry.name);
        let _guard = path_lock(state, &child_path).lock_owned().await;
        if has_pending_path(state, &child_path) {
            continue;
        }
        match local_map.get(&lower) {
            None => {
                create_one_placeholder(&dir_wide, &child_path, item, state.backend.is_read_only())
            }
            Some(existing) if !existing.is_dir && !item.entry.is_dir => {
                update_remote_placeholder(state, &existing.path, item).await;
            }
            Some(existing) if existing.is_dir && item.entry.is_dir => {
                if existing.is_regular_dir {
                    record_populated_dirs(state, [existing.path.clone()]);
                }
            }
            Some(existing) if !existing.is_dir && item.entry.is_dir => {
                if remove_stale_placeholder(state, &existing.path) {
                    create_one_placeholder(
                        &dir_wide,
                        &child_path,
                        item,
                        state.backend.is_read_only(),
                    );
                }
            }
            Some(existing) => {
                if remove_stale_dir(state, &existing.path) {
                    create_one_placeholder(
                        &dir_wide,
                        &child_path,
                        item,
                        state.backend.is_read_only(),
                    );
                }
            }
        }
    }
    for (lower, existing) in local_map {
        if remote_names.contains(&lower) {
            continue;
        }
        let _guard = path_lock(state, &existing.path).lock_owned().await;
        if has_pending_path(state, &existing.path) {
            continue;
        }
        if existing.is_dir {
            let _ = remove_stale_dir(state, &existing.path);
        } else {
            let _ = remove_stale_placeholder(state, &existing.path);
        }
    }
}

fn create_one_placeholder(
    dir_wide: &[u16],
    child_path: &Path,
    item: &PreparedPlaceholder,
    read_only: bool,
) {
    let wide_name = encode_wide(item.entry.name.as_ref());
    let mut info = [build_placeholder_info(item, &wide_name, read_only)];
    // SAFETY: `dir_wide` is NUL-terminated, and `info` points into `wide_name` and `item.identity`,
    // which outlive this synchronous call.
    if let Err(error) = unsafe {
        CfCreatePlaceholders(
            PCWSTR(dir_wide.as_ptr()),
            &mut info,
            CF_CREATE_FLAG_NONE,
            None,
        )
    } {
        eprintln!(
            "warning: Cloud Files refresh create failed for {}: {error}",
            child_path.display()
        );
    }
}

async fn update_remote_placeholder(state: &ProviderState, path: &Path, item: &PreparedPlaceholder) {
    let Ok((PlaceholderKind::InSync(Some(current)), pinned)) = inspect_placeholder_state(path)
    else {
        return;
    };
    if current.is_dir || current.key != item.entry.key {
        return;
    }
    if current.etag == item.entry.etag {
        reconcile_readonly(path, state.backend.is_read_only());
        return;
    }
    if pinned {
        update_pinned_file(state, path, &current, item).await;
        return;
    }
    let readonly = WritableAttrGuard::for_update(path, state.backend.is_read_only());
    let file = match std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .share_mode(FILE_SHARE_NONE.0)
        .open(path)
    {
        Ok(file) => file,
        Err(error) => {
            eprintln!(
                "warning: Cloud Files refresh open deferred for {}: {error}",
                path.display()
            );
            return;
        }
    };
    let handle = HANDLE(file.as_raw_handle());
    let Ok((PlaceholderKind::InSync(Some(now)), now_pinned)) = probe_placeholder_handle(handle)
    else {
        return;
    };
    if now.is_dir || now.key != current.key || now.etag != current.etag {
        return;
    }
    if now_pinned {
        drop(file);
        drop(readonly);
        update_pinned_file(state, path, &current, item).await;
        return;
    }
    let fs_meta = placeholder_fs_metadata(&item.entry, state.backend.is_read_only());
    // SAFETY: `file` keeps `handle` open across the call, and `fs_meta` and the identity are
    // borrowed locals.
    if let Err(error) = unsafe {
        CfUpdatePlaceholder(
            handle,
            Some(&fs_meta as *const CF_FS_METADATA),
            Some(item.identity.as_ptr().cast()),
            item.identity.len() as u32,
            None,
            CF_UPDATE_FLAG_VERIFY_IN_SYNC | CF_UPDATE_FLAG_MARK_IN_SYNC | CF_UPDATE_FLAG_DEHYDRATE,
            None,
            None,
        )
    } {
        eprintln!(
            "warning: Cloud Files placeholder update failed for {}: {error}",
            path.display()
        );
        return;
    }
    drop(file);
    readonly.commit();
}

fn pending_refresh_count(state: &ProviderState) -> usize {
    state
        .pending_refreshes
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .len()
}

fn has_pending_refresh(state: &ProviderState, path: &Path) -> bool {
    let needle = path_key(path);
    state
        .pending_refreshes
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .contains_key(&needle)
}

fn insert_journal_entry<T>(
    store: &Mutex<HashMap<String, T>>,
    path: &Path,
    key: &str,
    entry: T,
    save: impl Fn(&Path, &HashMap<String, T>) -> Result<(), CliError>,
) -> bool {
    let mut pending = store
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    let previous = pending.insert(key.to_string(), entry);
    if let Err(error) = save(path, &pending) {
        eprintln!(
            "warning: failed to persist Cloud Files journal {}: {error}",
            path.display()
        );
        match previous {
            Some(old) => {
                pending.insert(key.to_string(), old);
            }
            None => {
                pending.remove(key);
            }
        }
        return false;
    }
    true
}

fn record_pending_refresh(state: &ProviderState, key: &str, entry: PendingRefresh) -> bool {
    insert_journal_entry(
        &state.pending_refreshes,
        &state.refresh_path,
        key,
        entry,
        save_refreshes,
    )
}

fn drop_pending_refresh(state: &ProviderState, key: &str, file_id: i64) -> bool {
    remove_journal_entry(
        &state.pending_refreshes,
        &state.refresh_path,
        key,
        |entry| entry.file_id == file_id,
        save_refreshes,
    )
}

async fn stage_pinned_bytes(
    state: &ProviderState,
    key: &str,
    new_etag: &str,
    size: u64,
    stage_path: &Path,
) -> bool {
    let mut temp = match NamedTempFile::new_in(&state.state_dir) {
        Ok(temp) => temp,
        Err(error) => {
            eprintln!(
                "warning: Cloud Files pinned refresh stage create failed for '{key}': {error}"
            );
            return false;
        }
    };
    let mut written_total = 0u64;
    for chunk in plan_chunks(0, size, size, HYDRATION_CHUNK) {
        let bytes = match state.backend.fetch_range(key, new_etag, chunk).await {
            Ok(bytes) => bytes,
            Err(error) => {
                eprintln!(
                    "warning: Cloud Files pinned refresh download failed for '{key}': {error}"
                );
                return false;
            }
        };
        if let Err(error) = temp.as_file_mut().write_all(&bytes) {
            eprintln!(
                "warning: Cloud Files pinned refresh stage write failed for '{key}': {error}"
            );
            return false;
        }
        written_total = written_total.saturating_add(bytes.len() as u64);
    }
    if written_total != size
        || temp.as_file_mut().flush().is_err()
        || temp.as_file().sync_all().is_err()
    {
        eprintln!(
            "warning: Cloud Files pinned refresh size mismatch for '{key}' ({written_total} != {size})"
        );
        return false;
    }
    if let Err(error) = temp.persist(stage_path) {
        eprintln!(
            "warning: Cloud Files pinned refresh stage persist failed for {}: {error}",
            stage_path.display()
        );
        return false;
    }
    true
}

fn finalize_pinned_meta(
    handle: HANDLE,
    entry: &PendingRefresh,
    identity: &[u8],
    read_only: bool,
) -> bool {
    let meta_entry = CloudEntry {
        name: String::new(),
        key: entry.key.clone(),
        is_dir: false,
        size: entry.size,
        modified_secs: entry.modified_secs,
        etag: Some(entry.new_etag.clone()),
    };
    let mut fs_meta = placeholder_fs_metadata(&meta_entry, read_only);
    fs_meta.BasicInfo.FileAttributes |= FILE_ATTRIBUTE_PINNED.0;
    // SAFETY: the caller keeps `handle` open, and `fs_meta` and `identity` outlive the call.
    if let Err(error) = unsafe {
        CfUpdatePlaceholder(
            handle,
            Some(&fs_meta as *const CF_FS_METADATA),
            Some(identity.as_ptr().cast()),
            identity.len() as u32,
            None,
            CF_UPDATE_FLAG_MARK_IN_SYNC,
            None,
            None,
        )
    } {
        eprintln!(
            "warning: Cloud Files pinned metadata finalize failed for {}: {error}",
            entry.path.display()
        );
        return false;
    }
    true
}

fn file_md5(file: &mut std::fs::File) -> Option<String> {
    file.seek(SeekFrom::Start(0)).ok()?;
    let mut hasher = md5::Context::new();
    let mut buffer = [0u8; 64 * 1024];
    loop {
        let read = file.read(&mut buffer).ok()?;
        if read == 0 {
            break;
        }
        hasher.consume(&buffer[..read]);
    }
    Some(format!("\"{:x}\"", hasher.finalize()))
}

fn finish_refresh_entry(state: &ProviderState, entry_key: &str, file_id: i64, stage_path: &Path) {
    if drop_pending_refresh(state, entry_key, file_id) {
        let _ = std::fs::remove_file(stage_path);
    }
}

fn refresh_matches_base(
    file: &mut std::fs::File,
    handle: HANDLE,
    kind: Option<&PlaceholderKind>,
    entry: &PendingRefresh,
) -> bool {
    let live_usn = read_file_usn(handle);
    let live_size = file.metadata().ok().map(|meta| meta.len());
    if let Some(expected_usn) = entry.base_usn
        && expected_usn != 0
        && live_usn == expected_usn
        && entry.base_size == live_size
    {
        return true;
    }
    matches!(
        kind,
        Some(PlaceholderKind::InSync(Some(now)))
            if !now.is_dir
                && now.key == entry.key
                && now.etag.as_deref() == Some(entry.old_etag.as_str())
    ) && entry.base_size.is_none_or(|sz| Some(sz) == live_size)
        && file_md5(file).as_deref() == Some(entry.old_etag.as_str())
}

fn apply_pinned_stage(
    file: &mut std::fs::File,
    handle: HANDLE,
    entry: &PendingRefresh,
    identity: &[u8],
    read_only: bool,
) -> StageApply {
    let mut staged = match std::fs::File::open(&entry.staged_path) {
        Ok(staged) => staged,
        Err(_) => return StageApply::Untouched,
    };
    let Ok(stage_meta) = staged.metadata() else {
        return StageApply::Untouched;
    };
    if stage_meta.len() != entry.size {
        return StageApply::Untouched;
    }
    let current_len = file.metadata().map(|meta| meta.len()).unwrap_or(0);
    if entry.size > current_len && file.set_len(entry.size).is_err() {
        let _ = file.set_len(current_len);
        return StageApply::Untouched;
    }
    if staged.seek(SeekFrom::Start(0)).is_err()
        || file.seek(SeekFrom::Start(0)).is_err()
        || std::io::copy(&mut staged, file).is_err()
        || file.set_len(entry.size).is_err()
        || file.flush().is_err()
        || file.sync_all().is_err()
    {
        return StageApply::Interrupted;
    }
    if finalize_pinned_meta(handle, entry, identity, read_only) {
        StageApply::Applied
    } else {
        StageApply::Interrupted
    }
}

async fn update_pinned_file(
    state: &ProviderState,
    path: &Path,
    current: &FileIdentity,
    item: &PreparedPlaceholder,
) {
    let (Some(old_etag), Some(new_etag)) = (current.etag.as_deref(), item.entry.etag.as_deref())
    else {
        return;
    };
    let entry_key = path_key(path);
    let stage_path = refresh_stage_path(&state.state_dir, &state.root_id, &entry_key);
    if !stage_pinned_bytes(
        state,
        &item.entry.key,
        new_etag,
        item.entry.size,
        &stage_path,
    )
    .await
    {
        let _ = std::fs::remove_file(&stage_path);
        return;
    }
    let readonly = WritableAttrGuard::for_update(path, state.backend.is_read_only());
    let mut file = match std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .share_mode(FILE_SHARE_NONE.0)
        .open(path)
    {
        Ok(file) => file,
        Err(error) => {
            let _ = std::fs::remove_file(&stage_path);
            eprintln!(
                "warning: Cloud Files pinned update open deferred for {}: {error}",
                path.display()
            );
            return;
        }
    };
    let handle = HANDLE(file.as_raw_handle());
    let Ok((PlaceholderKind::InSync(Some(now)), _)) = probe_placeholder_handle(handle) else {
        let _ = std::fs::remove_file(&stage_path);
        return;
    };
    if now.is_dir || now.key != current.key || now.etag != current.etag {
        let _ = std::fs::remove_file(&stage_path);
        return;
    }
    let Some(file_id) = read_file_id(handle) else {
        let _ = std::fs::remove_file(&stage_path);
        return;
    };
    let raw_usn = read_file_usn(handle);
    let mut record = PendingRefresh {
        path: path.to_path_buf(),
        key: item.entry.key.clone(),
        file_id,
        old_etag: old_etag.to_string(),
        new_etag: new_etag.to_string(),
        size: item.entry.size,
        modified_secs: item.entry.modified_secs,
        staged_path: stage_path.clone(),
        base_usn: (raw_usn != 0).then_some(raw_usn),
        base_size: file.metadata().ok().map(|meta| meta.len()),
    };
    // Journal before modifying live placeholder bytes so crashes resume safely without erasing
    // subsequent local edits.
    if !record_pending_refresh(state, &entry_key, record.clone()) {
        let _ = std::fs::remove_file(&stage_path);
        return;
    }
    match apply_pinned_stage(
        &mut file,
        handle,
        &record,
        &item.identity,
        state.backend.is_read_only(),
    ) {
        StageApply::Applied => {
            drop(file);
            readonly.commit();
            finish_refresh_entry(state, &entry_key, file_id, &stage_path);
        }
        StageApply::Untouched => {
            drop(file);
            finish_refresh_entry(state, &entry_key, file_id, &stage_path);
        }
        StageApply::Interrupted => {
            let after_usn = read_file_usn(handle);
            record.base_usn = (after_usn != 0).then_some(after_usn);
            record.base_size = file.metadata().ok().map(|meta| meta.len());
            let _ = record_pending_refresh(state, &entry_key, record);
            eprintln!(
                "warning: Cloud Files pinned refresh interrupted for {}; keeping recovery stage",
                path.display()
            );
        }
    }
}

async fn replay_pending_refreshes(state: &ProviderState) {
    let entries: Vec<(String, PathBuf)> = state
        .pending_refreshes
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .iter()
        .map(|(key, entry)| (key.clone(), entry.path.clone()))
        .collect();
    for (entry_key, path) in entries {
        let _lock = path_lock(state, &path).lock_owned().await;
        reconcile_pending_refresh(state, &entry_key).await;
    }
}

fn try_apply_refresh(
    state: &ProviderState,
    entry_key: &str,
    entry: &mut PendingRefresh,
    identity: &[u8],
    allow_restage: bool,
) -> RefreshStep {
    let readonly = WritableAttrGuard::for_update(&entry.path, state.backend.is_read_only());
    let mut file = match std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .share_mode(FILE_SHARE_NONE.0)
        .open(&entry.path)
    {
        Ok(file) => file,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            finish_refresh_entry(state, entry_key, entry.file_id, &entry.staged_path);
            return RefreshStep::Done;
        }
        Err(_) => return RefreshStep::Done,
    };
    let handle = HANDLE(file.as_raw_handle());
    if read_file_id(handle) != Some(entry.file_id) {
        drop(file);
        finish_refresh_entry(state, entry_key, entry.file_id, &entry.staged_path);
        return RefreshStep::Done;
    }
    let kind = probe_placeholder_handle(handle).ok().map(|(k, _)| k);
    if matches!(
        kind,
        Some(PlaceholderKind::InSync(Some(ref now)))
            if !now.is_dir
                && now.key == entry.key
                && now.etag.as_deref() == Some(entry.new_etag.as_str())
    ) {
        drop(file);
        readonly.commit();
        finish_refresh_entry(state, entry_key, entry.file_id, &entry.staged_path);
        return RefreshStep::Done;
    }
    let live_size = file.metadata().ok().map(|meta| meta.len());
    if live_size == Some(entry.size)
        && file_md5(&mut file).as_deref() == Some(entry.new_etag.as_str())
    {
        if finalize_pinned_meta(handle, entry, identity, state.backend.is_read_only()) {
            drop(file);
            readonly.commit();
            finish_refresh_entry(state, entry_key, entry.file_id, &entry.staged_path);
        }
        return RefreshStep::Done;
    }
    if !refresh_matches_base(&mut file, handle, kind.as_ref(), entry) {
        drop(file);
        eprintln!(
            "warning: Cloud Files pinned refresh skipped for {}: local file changed concurrently; keeping local copy as conflict",
            entry.path.display()
        );
        finish_refresh_entry(state, entry_key, entry.file_id, &entry.staged_path);
        return RefreshStep::Done;
    }
    let stage_ready =
        std::fs::metadata(&entry.staged_path).is_ok_and(|meta| meta.len() == entry.size);
    if !stage_ready {
        return if allow_restage {
            RefreshStep::NeedsStage
        } else {
            RefreshStep::Done
        };
    }
    match apply_pinned_stage(
        &mut file,
        handle,
        entry,
        identity,
        state.backend.is_read_only(),
    ) {
        StageApply::Applied => {
            drop(file);
            readonly.commit();
            finish_refresh_entry(state, entry_key, entry.file_id, &entry.staged_path);
            RefreshStep::Done
        }
        StageApply::Untouched => {
            if allow_restage {
                RefreshStep::NeedsStage
            } else {
                RefreshStep::Done
            }
        }
        StageApply::Interrupted => {
            let after_usn = read_file_usn(handle);
            entry.base_usn = (after_usn != 0).then_some(after_usn);
            entry.base_size = file.metadata().ok().map(|meta| meta.len());
            let _ = record_pending_refresh(state, entry_key, entry.clone());
            RefreshStep::Done
        }
    }
}

async fn reconcile_pending_refresh(state: &ProviderState, entry_key: &str) {
    let entry = state
        .pending_refreshes
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .get(entry_key)
        .cloned();
    let Some(mut entry) = entry else {
        return;
    };
    let Ok(identity) = (FileIdentity {
        is_dir: false,
        key: entry.key.clone(),
        etag: Some(entry.new_etag.clone()),
    })
    .encode() else {
        return;
    };
    // Inspect the live placeholder FIRST so already-applied refreshes or local user edits resolve
    // without restaging remote bytes over S3.
    if matches!(
        try_apply_refresh(state, entry_key, &mut entry, &identity, true),
        RefreshStep::Done
    ) {
        return;
    }
    if !stage_pinned_bytes(
        state,
        &entry.key,
        &entry.new_etag,
        entry.size,
        &entry.staged_path,
    )
    .await
    {
        return;
    }
    let _ = try_apply_refresh(state, entry_key, &mut entry, &identity, false);
}

fn remove_stale_entry(state: &ProviderState, path: &Path, expect_dir: bool) -> bool {
    let Some(rel) = relative_to_root(&state.sync_root, path) else {
        return false;
    };
    let _readonly = WritableAttrGuard::clear_readonly(path);
    let wide = encode_wide(path.as_os_str());
    let flags = if expect_dir {
        FILE_FLAG_BACKUP_SEMANTICS | FILE_FLAG_OPEN_REPARSE_POINT
    } else {
        FILE_FLAG_OPEN_REPARSE_POINT
    };
    // SAFETY: `wide` is a NUL-terminated path that outlives the call, and the result is checked.
    let Ok(handle) = (unsafe {
        CreateFileW(
            PCWSTR(wide.as_ptr()),
            (DELETE | FILE_READ_ATTRIBUTES).0,
            FILE_SHARE_NONE,
            None,
            OPEN_EXISTING,
            flags,
            None,
        )
    }) else {
        return false;
    };
    let Some(file_id) = read_file_id(handle) else {
        // SAFETY: `handle` was opened above and no guard owns it yet, so this is its only close.
        unsafe {
            let _ = CloseHandle(handle);
        }
        return false;
    };
    // Drop handle before InternalDeleteGuard so NTFS fires NOTIFY_DELETE while file_id is guarded.
    let _internal = InternalDeleteGuard::new(state, file_id);
    let _guard = HandleGuard(handle);
    let owned = match inspect_placeholder_handle(handle) {
        Ok(PlaceholderKind::InSync(Some(id))) => {
            id.is_dir == expect_dir && binding_matches(&id, state.backend.prefix(), &rel)
        }
        Ok(PlaceholderKind::Dirty(Some(id))) if expect_dir => {
            id.is_dir && binding_matches(&id, state.backend.prefix(), &rel)
        }
        _ => false,
    };
    if !owned {
        return false;
    }
    let info = FILE_DISPOSITION_INFO {
        DeleteFile: u8::from(true),
    };
    // SAFETY: `_guard` keeps `handle` open, and the pointer and size describe the local `info`.
    unsafe {
        SetFileInformationByHandle(
            handle,
            FileDispositionInfo,
            (&info as *const FILE_DISPOSITION_INFO).cast(),
            size_of::<FILE_DISPOSITION_INFO>() as u32,
        )
    }
    .is_ok()
}

fn remove_stale_placeholder(state: &ProviderState, path: &Path) -> bool {
    remove_stale_entry(state, path, false)
}

fn is_provider_dir(state: &ProviderState, dir_path: &Path) -> bool {
    let Some(rel) = relative_to_root(&state.sync_root, dir_path) else {
        return false;
    };
    match inspect_placeholder(dir_path) {
        Ok(PlaceholderKind::InSync(Some(id)) | PlaceholderKind::Dirty(Some(id))) => {
            id.is_dir && binding_matches(&id, state.backend.prefix(), &rel)
        }
        _ => false,
    }
}

fn delete_dir_entry(state: &ProviderState, dir_path: &Path) -> bool {
    remove_stale_entry(state, dir_path, true)
}

/// Removes a stale provider-owned directory placeholder (and any clean placeholder subtree) only
/// when every descendant on disk is an in-sync provider placeholder with no pending local work.
fn remove_stale_dir(state: &ProviderState, dir_path: &Path) -> bool {
    if has_pending_child(state, dir_path) || !is_provider_dir(state, dir_path) {
        return false;
    }
    let mut stack = vec![dir_path.to_path_buf()];
    let mut sub_dirs = Vec::new();
    let mut clean_files = Vec::new();
    while let Some(current) = stack.pop() {
        let Ok(listing) = enumerate_on_disk(&current) else {
            return false;
        };
        if listing.has_links {
            return false;
        }
        for child in listing.children {
            if has_pending_path(state, &child.path) {
                return false;
            }
            if child.is_dir {
                if !is_provider_dir(state, &child.path) {
                    return false;
                }
                sub_dirs.push(child.path.clone());
                stack.push(child.path);
            } else {
                let Some(rel) = relative_to_root(&state.sync_root, &child.path) else {
                    return false;
                };
                let clean = matches!(
                    inspect_placeholder(&child.path),
                    Ok(PlaceholderKind::InSync(Some(id)))
                        if !id.is_dir && binding_matches(&id, state.backend.prefix(), &rel)
                );
                if !clean {
                    return false;
                }
                clean_files.push(child.path);
            }
        }
    }
    for file in &clean_files {
        if !remove_stale_placeholder(state, file) {
            return false;
        }
    }
    for sub in sub_dirs.iter().rev() {
        if !delete_dir_entry(state, sub) {
            return false;
        }
    }
    if !delete_dir_entry(state, dir_path) {
        return false;
    }
    let mut populated = state
        .populated_dirs
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    populated.remove(dir_path);
    for sub in sub_dirs {
        populated.remove(&sub);
    }
    true
}

async fn flush_pending(state: &ProviderState, pending: HashSet<PathBuf>) -> HashSet<PathBuf> {
    let mut remaining = HashSet::new();
    for path in pending {
        remaining.extend(sync_local_file(state, &path).await);
    }
    remaining
}

fn pending_rebind_paths(state: &ProviderState) -> Vec<PathBuf> {
    state
        .pending_renames
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .values()
        .map(|entry| entry.target_path.clone())
        .collect()
}

fn pending_rebind_count(state: &ProviderState) -> usize {
    state
        .pending_renames
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .len()
}

fn pending_rebind_entries(state: &ProviderState) -> Vec<(String, PathBuf, PathBuf)> {
    state
        .pending_renames
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .iter()
        .map(|(key, entry)| {
            (
                key.clone(),
                entry.source_path.clone(),
                entry.target_path.clone(),
            )
        })
        .collect()
}

async fn replay_pending_rebinds(state: &ProviderState) {
    for (key, source_path, target_path) in pending_rebind_entries(state) {
        let _locks = lock_paths(state, &source_path, &target_path).await;
        match reconcile_rebind(state, &key).await {
            RebindState::Done { dirty: None } => {}
            RebindState::Done { dirty: Some(path) } => {
                if !state.backend.is_read_only() {
                    let _ = state.retry_sender.send(path);
                }
            }
            RebindState::Retry => {
                let _ = state.retry_sender.send(target_path);
            }
        }
    }
}

fn scan_dirty_files(root: &Path) -> (HashSet<PathBuf>, Vec<PathBuf>, bool) {
    let mut dirty = HashSet::new();
    let mut discovered_dirs = Vec::new();
    let mut scan_failed = false;
    let mut dirs = vec![root.to_path_buf()];
    while let Some(dir) = dirs.pop() {
        let listing = match enumerate_on_disk(&dir) {
            Ok(listing) => listing,
            Err(error) => {
                eprintln!(
                    "warning: Cloud Files scan failed for {}: {error}",
                    dir.display()
                );
                scan_failed = true;
                continue;
            }
        };
        for child in listing.children {
            if child.is_dir {
                if child.populated_dir {
                    discovered_dirs.push(child.path.clone());
                }
                dirs.push(child.path);
                continue;
            }
            match inspect_placeholder(&child.path) {
                Ok(PlaceholderKind::InSync(_) | PlaceholderKind::Missing) => {}
                Ok(PlaceholderKind::Dirty(_) | PlaceholderKind::Regular) => {
                    dirty.insert(child.path);
                }
                Err(error) => {
                    eprintln!(
                        "warning: Cloud Files placeholder probe failed for {}: {error}",
                        child.path.display()
                    );
                    dirty.insert(child.path);
                    scan_failed = true;
                }
            }
        }
    }
    (dirty, discovered_dirs, scan_failed)
}

/// Lists only on-disk directory children using `FIND_FIRST_EX_ON_DISK_ENTRIES_ONLY` so unpopulated
/// Cloud Files directories never trigger on-demand `FETCH_PLACEHOLDERS` callbacks during scans.
fn enumerate_on_disk(dir: &Path) -> Result<DiskListing, std::io::Error> {
    let pattern = dir.join("*");
    let wide = encode_wide(pattern.as_os_str());
    // SAFETY: WIN32_FIND_DATAW holds only integers, FILETIMEs and u16 arrays; zero is valid.
    let mut data: WIN32_FIND_DATAW = unsafe { zeroed() };
    // SAFETY: `wide` is a NUL-terminated pattern and `data` is the WIN32_FIND_DATAW that
    // FindExInfoBasic fills; both outlive the call.
    let handle = unsafe {
        FindFirstFileExW(
            PCWSTR(wide.as_ptr()),
            FindExInfoBasic,
            (&mut data as *mut WIN32_FIND_DATAW).cast(),
            FindExSearchNameMatch,
            None,
            FIND_FIRST_EX_ON_DISK_ENTRIES_ONLY,
        )
    };
    let handle = match handle {
        Ok(handle) => handle,
        Err(error) => {
            let code = error.code();
            if code == ERROR_FILE_NOT_FOUND.to_hresult()
                || code == ERROR_PATH_NOT_FOUND.to_hresult()
                || code == ERROR_NO_MORE_FILES.to_hresult()
            {
                return Ok(DiskListing {
                    children: Vec::new(),
                    has_links: false,
                });
            }
            return Err(std::io::Error::other(error.to_string()));
        }
    };
    let _guard = FindGuard(handle);
    let mut children = Vec::new();
    let mut has_links = false;
    loop {
        let len = data
            .cFileName
            .iter()
            .position(|&ch| ch == 0)
            .unwrap_or(data.cFileName.len());
        let name = OsString::from_wide(&data.cFileName[..len]);
        if name != "." && name != ".." {
            let is_reparse = (data.dwFileAttributes & FILE_ATTRIBUTE_REPARSE_POINT.0) != 0;
            let is_link = is_reparse && matches!(data.dwReserved0, REPARSE_SYMLINK | REPARSE_MOUNT);
            if is_link {
                has_links = true;
            } else {
                let is_dir = (data.dwFileAttributes & FILE_ATTRIBUTE_DIRECTORY.0) != 0;
                let (populated_dir, is_regular_dir) = if is_dir {
                    // SAFETY: the call only reads the two integers it is passed.
                    let ph_state = unsafe {
                        CfGetPlaceholderStateFromAttributeTag(
                            data.dwFileAttributes,
                            data.dwReserved0,
                        )
                    };
                    let is_placeholder = ph_state.contains(CF_PLACEHOLDER_STATE_PLACEHOLDER);
                    let is_partial = ph_state.contains(CF_PLACEHOLDER_STATE_PARTIAL);
                    (is_placeholder && !is_partial, !is_placeholder)
                } else {
                    (false, false)
                };
                children.push(DiskChild {
                    path: dir.join(&name),
                    is_dir,
                    populated_dir,
                    is_regular_dir,
                });
            }
        }
        // SAFETY: `_guard` keeps the search handle open and `data` is a live WIN32_FIND_DATAW.
        match unsafe { FindNextFileW(handle, &mut data) } {
            Ok(()) => {}
            Err(error) if error.code() == ERROR_NO_MORE_FILES.to_hresult() => break,
            Err(error) => return Err(std::io::Error::other(error.to_string())),
        }
    }
    Ok(DiskListing {
        children,
        has_links,
    })
}

fn placeholder_fs_metadata(
    entry: &crate::mount::placeholder::CloudEntry,
    read_only: bool,
) -> CF_FS_METADATA {
    let filetime = unix_to_filetime(entry.modified_secs);
    let mut attributes = if entry.is_dir {
        FILE_ATTRIBUTE_DIRECTORY.0
    } else {
        FILE_ATTRIBUTE_NORMAL.0
    };
    if read_only && !entry.is_dir {
        attributes |= FILE_ATTRIBUTE_READONLY.0;
    }
    CF_FS_METADATA {
        BasicInfo: FILE_BASIC_INFO {
            CreationTime: filetime,
            LastAccessTime: filetime,
            LastWriteTime: filetime,
            ChangeTime: filetime,
            FileAttributes: attributes,
        },
        FileSize: entry.size as i64,
    }
}

fn build_placeholder_info(
    item: &PreparedPlaceholder,
    wide_name: &[u16],
    read_only: bool,
) -> CF_PLACEHOLDER_CREATE_INFO {
    CF_PLACEHOLDER_CREATE_INFO {
        RelativeFileName: PCWSTR(wide_name.as_ptr()),
        FsMetadata: placeholder_fs_metadata(&item.entry, read_only),
        FileIdentity: item.identity.as_ptr().cast(),
        FileIdentityLength: item.identity.len() as u32,
        Flags: CF_PLACEHOLDER_CREATE_FLAG_MARK_IN_SYNC,
        Result: HRESULT(0),
        CreateUsn: 0,
    }
}

// SAFETY: only Cloud Files calls this, with `info` valid for the call and the leaked
// `CallbackGate` as its context.
unsafe extern "system" fn on_fetch_placeholders(
    info: *const CF_CALLBACK_INFO,
    params: *const CF_CALLBACK_PARAMETERS,
) {
    // SAFETY: Cloud Files passes a valid `info` whose context is the leaked `CallbackGate`.
    let Some(entered) = (unsafe { callback_state(info) }) else {
        // SAFETY: `info` and `params` belong to this running FETCH_PLACEHOLDERS request.
        unsafe { fail_request(info, params, Request::Placeholders) };
        return;
    };
    // SAFETY: `info` is valid for this callback and `entered` is its own reference; a panic
    // only drops it, so asserting unwind safety is sound.
    let served = std::panic::catch_unwind(std::panic::AssertUnwindSafe(move || unsafe {
        let state: &ProviderState = &entered;
        let info_ref = &*info;
        let dir_path = full_path(info_ref);
        let relative_folder = relative_dir(state, info_ref);

        let entries = match state
            .runtime
            .block_on(state.backend.list_dir(&relative_folder))
        {
            Ok(list) => list,
            Err(error) => {
                eprintln!("warning: Cloud Files listing failed for '{relative_folder}': {error}");
                complete_placeholders(info_ref, &mut [], STATUS_CLOUD_FILE_UNSUCCESSFUL);
                return;
            }
        };

        // Always transfer the full directory listing before disabling on-demand population so
        // single-name lookups never hide sibling entries.
        let prepared = prepare_placeholders(entries, "*");
        let wide_names: Vec<Vec<u16>> = prepared
            .iter()
            .map(|item| encode_wide(item.entry.name.as_ref()))
            .collect();
        let mut placeholders: Vec<CF_PLACEHOLDER_CREATE_INFO> = prepared
            .iter()
            .zip(wide_names.iter())
            .map(|(item, wide_name)| {
                build_placeholder_info(item, wide_name, state.backend.is_read_only())
            })
            .collect();

        if complete_placeholders(info_ref, &mut placeholders, STATUS_SUCCESS) {
            record_populated_dirs(state, std::iter::once(dir_path));
        }
    }));
    if served.is_err() {
        // SAFETY: `info` and `params` belong to this running FETCH_PLACEHOLDERS request.
        unsafe { fail_request(info, params, Request::Placeholders) };
    }
}

// SAFETY: only Cloud Files calls this, with `info` and FETCH_DATA `params` valid for the
// call and the leaked `CallbackGate` as its context.
unsafe extern "system" fn on_fetch_data(
    info: *const CF_CALLBACK_INFO,
    params: *const CF_CALLBACK_PARAMETERS,
) {
    // SAFETY: Cloud Files passes a valid `info` whose context is the leaked `CallbackGate`.
    let Some(entered) = (unsafe { callback_state(info) }) else {
        // SAFETY: `info` and `params` belong to this running FETCH_DATA request.
        unsafe { fail_request(info, params, Request::Data) };
        return;
    };
    // SAFETY: `info` and `params` are valid for this callback, `params` holds the FetchData
    // member, and `entered` is its own reference; a panic only drops it.
    let served = std::panic::catch_unwind(std::panic::AssertUnwindSafe(move || unsafe {
        let state: &ProviderState = &entered;
        let info_ref = &*info;
        let fetch = (*params).Anonymous.FetchData;
        let offset = fetch.RequiredFileOffset.max(0) as u64;
        let length = fetch.RequiredLength.max(0) as u64;
        let file_size = info_ref.FileSize.max(0) as u64;
        let transfer_key = info_ref.TransferKey;

        let identity = match decode_identity(info_ref) {
            Ok(id) if !id.is_dir => id,
            _ => {
                let _ = transfer_chunk(
                    info_ref,
                    &[],
                    offset,
                    length,
                    STATUS_CLOUD_FILE_UNSUCCESSFUL,
                );
                return;
            }
        };
        let local_path = full_path(info_ref);
        let matches_path = relative_to_root(&state.sync_root, &local_path)
            .is_some_and(|rel| binding_matches(&identity, state.backend.prefix(), &rel));
        if !matches_path {
            let _ = transfer_chunk(
                info_ref,
                &[],
                offset,
                length,
                STATUS_CLOUD_FILE_METADATA_CORRUPT,
            );
            return;
        }

        let chunks = plan_chunks(offset, length, file_size, HYDRATION_CHUNK);
        if chunks.is_empty() {
            let _ = transfer_chunk(info_ref, &[], offset, 0, STATUS_SUCCESS);
            return;
        }

        let end = offset.saturating_add(length).min(file_size);
        let total: i64 = chunks.iter().map(|chunk| chunk.length as i64).sum();
        let mut completed: i64 = 0;
        let Some(pinned_etag) = identity.etag.as_deref() else {
            let _ = transfer_chunk(
                info_ref,
                &[],
                offset,
                end.saturating_sub(offset),
                STATUS_CLOUD_FILE_METADATA_CORRUPT,
            );
            return;
        };

        for chunk in chunks {
            let remaining = end.saturating_sub(chunk.offset);
            if is_cancelled(state, transfer_key) {
                clear_cancelled(state, transfer_key);
                let _ = transfer_chunk(
                    info_ref,
                    &[],
                    chunk.offset,
                    remaining,
                    STATUS_CLOUD_FILE_REQUEST_CANCELED,
                );
                return;
            }
            let data = match state.runtime.block_on(state.backend.fetch_range(
                &identity.key,
                pinned_etag,
                chunk,
            )) {
                Ok(bytes) if bytes.len() as u64 == chunk.length => bytes,
                Ok(_) => {
                    let _ = transfer_chunk(
                        info_ref,
                        &[],
                        chunk.offset,
                        remaining,
                        STATUS_CLOUD_FILE_UNSUCCESSFUL,
                    );
                    return;
                }
                Err(error) => {
                    eprintln!(
                        "warning: Cloud Files hydration failed for '{}': {error}",
                        identity.key
                    );
                    let _ = transfer_chunk(
                        info_ref,
                        &[],
                        chunk.offset,
                        remaining,
                        STATUS_CLOUD_FILE_UNSUCCESSFUL,
                    );
                    return;
                }
            };
            if !transfer_chunk(info_ref, &data, chunk.offset, chunk.length, STATUS_SUCCESS) {
                clear_cancelled(state, transfer_key);
                return;
            }
            completed += data.len() as i64;
            let _ =
                CfReportProviderProgress(info_ref.ConnectionKey, transfer_key, total, completed);
        }
        clear_cancelled(state, transfer_key);
    }));
    if served.is_err() {
        // SAFETY: `info` and `params` belong to this running FETCH_DATA request.
        unsafe { fail_request(info, params, Request::Data) };
    }
}

// SAFETY: only Cloud Files calls this, with `info` valid for the call and the leaked
// `CallbackGate` as its context.
unsafe extern "system" fn on_cancel_fetch(
    info: *const CF_CALLBACK_INFO,
    _params: *const CF_CALLBACK_PARAMETERS,
) {
    // SAFETY: `info` is valid for this callback, and the state is the callback's own
    // reference from the gate.
    let _ = std::panic::catch_unwind(|| unsafe {
        let Some(entered) = callback_state(info) else {
            return;
        };
        let state: &ProviderState = &entered;
        if let Ok(mut guard) = state.cancelled.lock() {
            guard.insert((*info).TransferKey);
        }
    });
}

// SAFETY: only Cloud Files calls this, with `info` and NOTIFY_DELETE `params` valid for the
// call and the leaked `CallbackGate` as its context.
unsafe extern "system" fn on_notify_delete(
    info: *const CF_CALLBACK_INFO,
    params: *const CF_CALLBACK_PARAMETERS,
) {
    // SAFETY: Cloud Files passes a valid `info` whose context is the leaked `CallbackGate`.
    let Some(entered) = (unsafe { callback_state(info) }) else {
        // SAFETY: `info` and `params` belong to this running NOTIFY_DELETE request.
        unsafe { fail_request(info, params, Request::Delete) };
        return;
    };
    // SAFETY: `info` and `params` are valid for this callback, `params` holds the Delete
    // member, and `entered` is its own reference; a panic only drops it.
    let served = std::panic::catch_unwind(std::panic::AssertUnwindSafe(move || unsafe {
        let state: &ProviderState = &entered;
        let info_ref = &*info;
        let is_internal = state
            .internal_deletes
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .contains(&info_ref.FileId);
        if is_internal {
            let _ = ack_delete(info_ref, STATUS_SUCCESS);
            return;
        }
        if state.backend.is_read_only() {
            let _ = ack_delete(info_ref, STATUS_CLOUD_FILE_READ_ONLY_VOLUME);
            return;
        }
        let flags = (*params).Anonymous.Delete.Flags;
        if flags.contains(CF_CALLBACK_DELETE_FLAG_IS_UNDELETE) {
            if drop_delete_id(state, info_ref.FileId) {
                let _ = ack_delete(info_ref, STATUS_SUCCESS);
            } else {
                let _ = ack_delete(info_ref, STATUS_CLOUD_FILE_UNSUCCESSFUL);
            }
            return;
        }
        let is_dir = flags.contains(CF_CALLBACK_DELETE_FLAG_IS_DIRECTORY);
        let Ok(identity) = decode_identity(info_ref) else {
            let _ = ack_delete(info_ref, STATUS_SUCCESS);
            return;
        };
        let local_path = full_path(info_ref);
        let matches_path = relative_to_root(&state.sync_root, &local_path)
            .is_some_and(|rel| binding_matches(&identity, state.backend.prefix(), &rel));
        if !matches_path {
            let _ = ack_delete(info_ref, STATUS_CLOUD_FILE_METADATA_CORRUPT);
            return;
        }
        let target_is_dir = identity.is_dir || is_dir;
        let delete_key = if target_is_dir {
            if identity.key.is_empty() || identity.key.ends_with('/') {
                identity.key
            } else {
                format!("{}/", identity.key)
            }
        } else {
            identity.key
        };
        let (delete_etag, delete_version) = if target_is_dir {
            match state
                .runtime
                .block_on(state.backend.inspect_empty_dir(&delete_key))
            {
                Ok(DirState::EmptyWithMarker { etag, version_id }) => {
                    (Some(etag), Some(version_id))
                }
                Ok(DirState::EmptyNoMarker) => (None, None),
                Ok(DirState::NonEmpty) => {
                    eprintln!(
                        "warning: refusing non-empty folder delete for '{delete_key}'; delete files inside first"
                    );
                    let _ = ack_delete(info_ref, STATUS_CLOUD_FILE_NOT_SUPPORTED);
                    return;
                }
                Ok(DirState::EmptyWeakMarker) => {
                    eprintln!(
                        "warning: refusing folder delete for '{delete_key}' because marker lacks a strong ETag or version ID"
                    );
                    let _ = ack_delete(info_ref, STATUS_CLOUD_FILE_NOT_SUPPORTED);
                    return;
                }
                Err(error) => {
                    eprintln!("warning: Cloud Files folder emptiness check failed: {error}");
                    let _ = ack_delete(info_ref, STATUS_CLOUD_FILE_UNSUCCESSFUL);
                    return;
                }
            }
        } else {
            let Some(etag) = identity.etag else {
                let _ = ack_delete(info_ref, STATUS_CLOUD_FILE_METADATA_CORRUPT);
                return;
            };
            (Some(etag), None)
        };

        let _lock = state
            .runtime
            .block_on(path_lock(state, &local_path).lock_owned());
        let entry_key = path_key(&local_path);
        let rename_conflict = state
            .pending_renames
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .values()
            .any(|entry| {
                entry.file_id == info_ref.FileId
                    || path_key(&entry.source_path) == entry_key
                    || path_key(&entry.target_path) == entry_key
            });
        let upload_conflict = state
            .pending_uploads
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .values()
            .any(|entry| entry.file_id == info_ref.FileId || path_key(&entry.path) == entry_key);
        let refresh_conflict = state
            .pending_refreshes
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .values()
            .any(|entry| entry.file_id == info_ref.FileId || path_key(&entry.path) == entry_key);
        if rename_conflict || upload_conflict || refresh_conflict {
            let _ = ack_delete(info_ref, STATUS_CLOUD_FILE_UNSUCCESSFUL);
            return;
        }
        // An empty folder with no remote marker has no S3 object to delete; do not journal a
        // deferred delete that could later remove a replacement marker created by another client.
        if target_is_dir && delete_etag.is_none() {
            let _ = ack_delete(info_ref, STATUS_SUCCESS);
            return;
        }
        let intent = PendingDelete {
            path: local_path.clone(),
            key: delete_key,
            is_dir: target_is_dir,
            etag: delete_etag,
            version_id: delete_version,
            file_id: info_ref.FileId,
            completed: false,
        };
        let journal_ok = {
            let mut pending = state
                .pending_deletes
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            let conflict = pending.values().any(|entry| {
                entry.file_id == info_ref.FileId || path_key(&entry.path) == entry_key
            });
            if conflict {
                false
            } else {
                pending.insert(entry_key.clone(), intent);
                if let Err(error) = save_deletes(&state.delete_path, &pending) {
                    eprintln!(
                        "warning: failed to persist Cloud Files delete intent {}: {error}",
                        state.delete_path.display()
                    );
                    pending.remove(&entry_key);
                    false
                } else {
                    true
                }
            }
        };
        if !journal_ok {
            let _ = ack_delete(info_ref, STATUS_CLOUD_FILE_UNSUCCESSFUL);
            return;
        }
        if !ack_delete(info_ref, STATUS_SUCCESS) {
            let _ = mark_delete_complete(state, info_ref.FileId);
            let _ = state.retry_sender.send(local_path);
        }
    }));
    if served.is_err() {
        // SAFETY: `info` and `params` belong to this running NOTIFY_DELETE request.
        unsafe { fail_request(info, params, Request::Delete) };
    }
}

// SAFETY: only Cloud Files calls this, with `info` valid for the call and the leaked
// `CallbackGate` as its context.
unsafe extern "system" fn on_delete_complete(
    info: *const CF_CALLBACK_INFO,
    _params: *const CF_CALLBACK_PARAMETERS,
) {
    // SAFETY: `info` is valid for this callback, and the state is the callback's own
    // reference from the gate.
    let _ = std::panic::catch_unwind(|| unsafe {
        let Some(entered) = callback_state(info) else {
            return;
        };
        let state: &ProviderState = &entered;
        let info_ref = &*info;
        let Some((delete_key, path)) = mark_delete_complete(state, info_ref.FileId) else {
            return;
        };
        let _lock = state.runtime.block_on(path_lock(state, &path).lock_owned());
        if !state.runtime.block_on(reconcile_delete(state, &delete_key)) {
            let _ = state.retry_sender.send(path);
        }
    });
}

fn pending_delete_paths(state: &ProviderState) -> Vec<PathBuf> {
    state
        .pending_deletes
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .values()
        .map(|entry| entry.path.clone())
        .collect()
}

fn pending_delete_count(state: &ProviderState) -> usize {
    state
        .pending_deletes
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .len()
}

fn pending_delete_entries(state: &ProviderState) -> Vec<(String, PathBuf)> {
    state
        .pending_deletes
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .iter()
        .map(|(key, entry)| (key.clone(), entry.path.clone()))
        .collect()
}

async fn replay_pending_deletes(state: &ProviderState) {
    for (key, path) in pending_delete_entries(state) {
        let _lock = path_lock(state, &path).lock_owned().await;
        if !reconcile_delete(state, &key).await {
            let _ = state.retry_sender.send(path);
        }
    }
}

fn find_delete_path(state: &ProviderState, path: &Path) -> Option<String> {
    let needle = path_key(path);
    let pending = state
        .pending_deletes
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    pending.contains_key(&needle).then_some(needle)
}

fn mark_delete_complete(state: &ProviderState, file_id: i64) -> Option<(String, PathBuf)> {
    let mut pending = state
        .pending_deletes
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    let key = pending
        .iter()
        .find(|(_, entry)| entry.file_id == file_id)
        .map(|(key, _)| key.clone())?;
    let entry = pending.get_mut(&key)?;
    entry.completed = true;
    Some((key, entry.path.clone()))
}

fn remove_journal_entry<T: Clone>(
    store: &Mutex<HashMap<String, T>>,
    path: &Path,
    key: &str,
    matches_id: impl Fn(&T) -> bool,
    save: impl Fn(&Path, &HashMap<String, T>) -> Result<(), CliError>,
) -> bool {
    let mut pending = store
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    let Some(existing) = pending.get(key).cloned() else {
        return true;
    };
    if !matches_id(&existing) {
        return true;
    }
    pending.remove(key);
    if let Err(error) = save(path, &pending) {
        eprintln!(
            "warning: failed to update Cloud Files journal {}: {error}",
            path.display()
        );
        pending.insert(key.to_string(), existing);
        return false;
    }
    true
}

fn remove_pending_delete(state: &ProviderState, key: &str, file_id: i64) -> bool {
    remove_journal_entry(
        &state.pending_deletes,
        &state.delete_path,
        key,
        |entry| entry.file_id == file_id,
        save_deletes,
    )
}

fn drop_delete_id(state: &ProviderState, file_id: i64) -> bool {
    let key = state
        .pending_deletes
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .iter()
        .find(|(_, entry)| entry.file_id == file_id)
        .map(|(key, _)| key.clone());
    match key {
        Some(key) => remove_pending_delete(state, &key, file_id),
        None => true,
    }
}

async fn reconcile_delete(state: &ProviderState, key: &str) -> bool {
    let entry = state
        .pending_deletes
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .get(key)
        .cloned();
    let Some(entry) = entry else {
        return true;
    };
    if !entry.completed {
        return false;
    }
    match probe_entry_id(&entry.path) {
        Ok(Some(existing_id)) if existing_id == entry.file_id => {
            // Local delete was cancelled or failed; keep the remote object untouched.
            return remove_pending_delete(state, key, entry.file_id);
        }
        Ok(_) => {}
        Err(error) => {
            eprintln!(
                "warning: deferred Cloud Files delete probe for {}: {error}",
                entry.path.display()
            );
            return false;
        }
    }
    if state.backend.is_read_only() {
        return false;
    }
    if entry.is_dir {
        let (Some(etag), Some(version_id)) = (entry.etag.as_deref(), entry.version_id.as_deref())
        else {
            return remove_pending_delete(state, key, entry.file_id);
        };
        match state
            .backend
            .delete_dir_matched(&entry.key, etag, version_id)
            .await
        {
            Ok(DeleteMatch::Deleted | DeleteMatch::Missing) => {
                remove_pending_delete(state, key, entry.file_id)
            }
            Ok(DeleteMatch::Mismatch) => {
                eprintln!(
                    "warning: remote folder '{}' changed or gained children before delete completed; keeping remote folder",
                    entry.key
                );
                remove_pending_delete(state, key, entry.file_id)
            }
            Err(error) => {
                eprintln!(
                    "warning: deferred Cloud Files folder delete for '{}': {error}",
                    entry.key
                );
                false
            }
        }
    } else {
        let Some(etag) = entry.etag.as_deref() else {
            return remove_pending_delete(state, key, entry.file_id);
        };
        match state.backend.delete_matched(&entry.key, etag).await {
            Ok(DeleteMatch::Deleted | DeleteMatch::Missing) => {
                remove_pending_delete(state, key, entry.file_id)
            }
            Ok(DeleteMatch::Mismatch) => {
                eprintln!(
                    "warning: remote object '{}' changed before local delete completed; keeping newer remote version",
                    entry.key
                );
                remove_pending_delete(state, key, entry.file_id)
            }
            Err(error) => {
                eprintln!(
                    "warning: deferred Cloud Files delete for '{}': {error}",
                    entry.key
                );
                false
            }
        }
    }
}

// SAFETY: only Cloud Files calls this, with `info` and NOTIFY_RENAME `params` valid for the
// call and the leaked `CallbackGate` as its context.
unsafe extern "system" fn on_notify_rename(
    info: *const CF_CALLBACK_INFO,
    params: *const CF_CALLBACK_PARAMETERS,
) {
    // SAFETY: Cloud Files passes a valid `info` whose context is the leaked `CallbackGate`.
    let Some(entered) = (unsafe { callback_state(info) }) else {
        // SAFETY: `info` and `params` belong to this running NOTIFY_RENAME request.
        unsafe { fail_request(info, params, Request::Rename) };
        return;
    };
    // SAFETY: `info` and `params` are valid for this callback, `params` holds the Rename
    // member, and `entered` is its own reference; a panic only drops it.
    let served = std::panic::catch_unwind(std::panic::AssertUnwindSafe(move || unsafe {
        let state: &ProviderState = &entered;
        let info_ref = &*info;
        if state.backend.is_read_only() {
            let _ = ack_rename(info_ref, STATUS_CLOUD_FILE_READ_ONLY_VOLUME);
            return;
        }
        let rename = (*params).Anonymous.Rename;
        let is_dir = rename.Flags.contains(CF_CALLBACK_RENAME_FLAG_IS_DIRECTORY);
        let target_in_scope = rename
            .Flags
            .contains(CF_CALLBACK_RENAME_FLAG_TARGET_IN_SCOPE);

        let Ok(source) = decode_identity(info_ref) else {
            let _ = ack_rename(info_ref, STATUS_SUCCESS);
            return;
        };
        // Refuse folder renames so non-atomic S3 tree moves never leave partial remote state or
        // stale placeholder bindings on populated descendant files.
        if source.is_dir || is_dir {
            let _ = ack_rename(info_ref, STATUS_CLOUD_FILE_NOT_SUPPORTED);
            return;
        }
        let source_path = full_path(info_ref);
        let matches_path = relative_to_root(&state.sync_root, &source_path)
            .is_some_and(|rel| binding_matches(&source, state.backend.prefix(), &rel));
        if !matches_path {
            let _ = ack_rename(info_ref, STATUS_CLOUD_FILE_METADATA_CORRUPT);
            return;
        }
        let Some(source_etag) = source.etag.as_deref() else {
            let _ = ack_rename(info_ref, STATUS_CLOUD_FILE_METADATA_CORRUPT);
            return;
        };

        // Refuse moves out of the sync root until deletion can be journaled and deferred to
        // confirmed local rename completion.
        if !target_in_scope {
            let _ = ack_rename(info_ref, STATUS_CLOUD_FILE_NOT_SUPPORTED);
            return;
        }
        let volume = read_pcwstr(info_ref.VolumeDosName);
        let target_path = read_pcwstr(rename.TargetPath);
        let target_full = PathBuf::from(format!("{volume}{target_path}"));
        let _locks = state
            .runtime
            .block_on(lock_paths(state, &source_path, &target_full));
        let was_in_sync = match inspect_placeholder(&source_path) {
            Ok(PlaceholderKind::InSync(_)) => true,
            Ok(PlaceholderKind::Dirty(_)) => false,
            Ok(PlaceholderKind::Regular | PlaceholderKind::Missing) | Err(_) => {
                let _ = ack_rename(info_ref, STATUS_CLOUD_FILE_UNSUCCESSFUL);
                return;
            }
        };
        let new_key = match relative_to_root(&state.sync_root, &target_full)
            .ok_or_else(|| CliError::usage("rename target fell outside sync root"))
            .and_then(|relative_target| object_key(state.backend.prefix(), &relative_target))
        {
            Ok(key) => key,
            Err(error) => {
                eprintln!("warning: Cloud Files rename rejected: {error}");
                let _ = ack_rename(info_ref, STATUS_CLOUD_FILE_UNSUCCESSFUL);
                return;
            }
        };
        let target_key = path_key(&target_full);
        let source_key_path = path_key(&source_path);
        // Case-only or NTFS-equivalent renames between distinct S3 keys cannot be disambiguated
        // by target-first path probes during recovery.
        if source.key != new_key {
            if source_key_path == target_key {
                let _ = ack_rename(info_ref, STATUS_CLOUD_FILE_NOT_SUPPORTED);
                return;
            }
            match probe_file_id(&target_full) {
                Ok(Some(existing_id)) if existing_id == info_ref.FileId => {
                    let _ = ack_rename(info_ref, STATUS_CLOUD_FILE_NOT_SUPPORTED);
                    return;
                }
                Ok(_) => {}
                Err(error) => {
                    eprintln!(
                        "warning: Cloud Files rename target probe failed for {}: {error}",
                        target_full.display()
                    );
                    let _ = ack_rename(info_ref, STATUS_CLOUD_FILE_UNSUCCESSFUL);
                    return;
                }
            }
        }
        let intent = PendingRebind {
            source_path: source_path.clone(),
            target_path: target_full.clone(),
            source_key: source.key.clone(),
            target_key: new_key.clone(),
            source_etag: source_etag.to_string(),
            preserve_in_sync: was_in_sync,
            file_id: info_ref.FileId,
            phase: RenamePhase::CopyPending,
            completed: false,
        };
        let delete_conflict = state
            .pending_deletes
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .values()
            .any(|entry| {
                entry.file_id == info_ref.FileId
                    || path_key(&entry.path) == target_key
                    || path_key(&entry.path) == source_key_path
            });
        let upload_conflict = state
            .pending_uploads
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .values()
            .any(|entry| {
                entry.file_id == info_ref.FileId
                    || path_key(&entry.path) == target_key
                    || path_key(&entry.path) == source_key_path
            });
        let refresh_conflict = state
            .pending_refreshes
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .values()
            .any(|entry| {
                entry.file_id == info_ref.FileId
                    || path_key(&entry.path) == target_key
                    || path_key(&entry.path) == source_key_path
            });
        let journal_ok = if delete_conflict || upload_conflict || refresh_conflict {
            false
        } else {
            let mut pending = state
                .pending_renames
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            let conflict = pending.values().any(|entry| {
                entry.file_id == info_ref.FileId
                    || path_key(&entry.target_path) == target_key
                    || path_key(&entry.source_path) == target_key
                    || path_key(&entry.target_path) == source_key_path
                    || path_key(&entry.source_path) == source_key_path
            });
            if conflict {
                false
            } else {
                pending.insert(target_key.clone(), intent);
                if let Err(error) = save_rebinds(&state.rebind_path, &pending) {
                    eprintln!(
                        "warning: failed to persist Cloud Files rename intent {}: {error}",
                        state.rebind_path.display()
                    );
                    pending.remove(&target_key);
                    false
                } else {
                    true
                }
            }
        };
        if !journal_ok {
            let _ = ack_rename(info_ref, STATUS_CLOUD_FILE_UNSUCCESSFUL);
            return;
        }

        let target_etag = match state.runtime.block_on(state.backend.copy_create(
            &source.key,
            &new_key,
            source_etag,
        )) {
            CopyOutcome::Created(etag) => etag,
            CopyOutcome::Refused(error) => {
                eprintln!("warning: Cloud Files rename refused: {error}");
                let keep_dirty_conflict = !was_in_sync
                    && !matches!(
                        state.runtime.block_on(state.backend.head_object(&source.key)),
                        Ok(ObjectHead::Strong(ref etag))
                            if etag.trim_matches('"') == source_etag.trim_matches('"')
                    );
                if keep_dirty_conflict
                    || !remove_pending_rebind(state, &target_key, info_ref.FileId)
                {
                    let _ = mark_rebind_complete(state, info_ref.FileId);
                    let _ = state.retry_sender.send(target_full);
                }
                let _ = ack_rename(info_ref, STATUS_CLOUD_FILE_UNSUCCESSFUL);
                return;
            }
            CopyOutcome::Uncertain(error) => {
                eprintln!("warning: Cloud Files rename copy uncertain: {error}");
                let _ = mark_rebind_complete(state, info_ref.FileId);
                let _ = state.retry_sender.send(target_full);
                let _ = ack_rename(info_ref, STATUS_CLOUD_FILE_UNSUCCESSFUL);
                return;
            }
        };

        if !update_rebind_phase(
            state,
            &target_key,
            info_ref.FileId,
            RenamePhase::DeletePending {
                target_etag: target_etag.clone(),
            },
        ) {
            if source.key != new_key {
                let cleaned = matches!(
                    state
                        .runtime
                        .block_on(state.backend.delete_matched(&new_key, &target_etag)),
                    Ok(DeleteMatch::Deleted | DeleteMatch::Missing | DeleteMatch::Mismatch)
                );
                if !cleaned {
                    let _ = mark_rebind_complete(state, info_ref.FileId);
                    let _ = state.retry_sender.send(target_full);
                    let _ = ack_rename(info_ref, STATUS_CLOUD_FILE_UNSUCCESSFUL);
                    return;
                }
            }
            if !remove_pending_rebind(state, &target_key, info_ref.FileId) {
                let _ = mark_rebind_complete(state, info_ref.FileId);
                let _ = state.retry_sender.send(target_full);
            }
            let _ = ack_rename(info_ref, STATUS_CLOUD_FILE_UNSUCCESSFUL);
            return;
        }

        if source.key != new_key {
            let deleted = match state
                .runtime
                .block_on(state.backend.delete_matched(&source.key, source_etag))
            {
                Ok(DeleteMatch::Deleted | DeleteMatch::Missing) => true,
                Ok(DeleteMatch::Mismatch) => {
                    eprintln!("warning: Cloud Files rename source changed before delete");
                    false
                }
                Err(error) => {
                    eprintln!("warning: Cloud Files rename source delete failed: {error}");
                    false
                }
            };
            if !deleted {
                let _ = mark_rebind_complete(state, info_ref.FileId);
                let _ = state.retry_sender.send(target_full);
                let _ = ack_rename(info_ref, STATUS_CLOUD_FILE_UNSUCCESSFUL);
                return;
            }
        }

        let encoded = match (FileIdentity {
            is_dir: false,
            key: new_key,
            etag: Some(target_etag),
        })
        .encode()
        {
            Ok(encoded) => encoded,
            Err(error) => {
                eprintln!("warning: Cloud Files target identity encode failed: {error}");
                let _ = mark_rebind_complete(state, info_ref.FileId);
                let _ = state.retry_sender.send(target_full);
                let _ = ack_rename(info_ref, STATUS_CLOUD_FILE_UNSUCCESSFUL);
                return;
            }
        };
        if !update_rebind_phase(
            state,
            &target_key,
            info_ref.FileId,
            RenamePhase::LocalPending {
                target_identity: encoded,
            },
        ) {
            let _ = mark_rebind_complete(state, info_ref.FileId);
            let _ = state.retry_sender.send(target_full);
            let _ = ack_rename(info_ref, STATUS_CLOUD_FILE_UNSUCCESSFUL);
            return;
        }
        if !ack_rename(info_ref, STATUS_SUCCESS) {
            let _ = mark_rebind_complete(state, info_ref.FileId);
            let _ = state.retry_sender.send(target_full);
        }
    }));
    if served.is_err() {
        // SAFETY: `info` and `params` belong to this running NOTIFY_RENAME request.
        unsafe { fail_request(info, params, Request::Rename) };
    }
}

// SAFETY: only Cloud Files calls this, with `info` valid for the call and the leaked
// `CallbackGate` as its context.
unsafe extern "system" fn on_rename_complete(
    info: *const CF_CALLBACK_INFO,
    _params: *const CF_CALLBACK_PARAMETERS,
) {
    // SAFETY: `info` is valid for this callback, and the state is the callback's own
    // reference from the gate.
    let _ = std::panic::catch_unwind(|| unsafe {
        let Some(entered) = callback_state(info) else {
            return;
        };
        let state: &ProviderState = &entered;
        let info_ref = &*info;
        let Some((rebind_key, source_path, target_path)) =
            mark_rebind_complete(state, info_ref.FileId)
        else {
            return;
        };
        let _locks = state
            .runtime
            .block_on(lock_paths(state, &source_path, &target_path));
        match state.runtime.block_on(reconcile_rebind(state, &rebind_key)) {
            RebindState::Done { dirty: None } => {}
            RebindState::Done { dirty: Some(path) } => {
                if !state.backend.is_read_only() {
                    let _ = state.retry_sender.send(path);
                }
            }
            RebindState::Retry => {
                let _ = state.retry_sender.send(target_path);
            }
        }
    });
}

fn update_rebind_phase(state: &ProviderState, key: &str, file_id: i64, phase: RenamePhase) -> bool {
    let mut pending = state
        .pending_renames
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    let previous = match pending.get_mut(key) {
        Some(entry) if entry.file_id == file_id => Some(std::mem::replace(&mut entry.phase, phase)),
        _ => None,
    };
    let Some(previous) = previous else {
        return false;
    };
    if let Err(error) = save_rebinds(&state.rebind_path, &pending) {
        eprintln!(
            "warning: failed to persist Cloud Files rename phase {}: {error}",
            state.rebind_path.display()
        );
        if let Some(entry) = pending.get_mut(key)
            && entry.file_id == file_id
        {
            entry.phase = previous;
        }
        return false;
    }
    true
}

fn mark_rebind_complete(state: &ProviderState, file_id: i64) -> Option<(String, PathBuf, PathBuf)> {
    let mut pending = state
        .pending_renames
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    let key = pending
        .iter()
        .find(|(_, entry)| entry.file_id == file_id)
        .map(|(key, _)| key.clone())?;
    let entry = pending.get_mut(&key)?;
    // `completed` is an in-memory IRP latch; restarts load all entries with `completed = true`.
    entry.completed = true;
    Some((key, entry.source_path.clone(), entry.target_path.clone()))
}

fn find_rebind_path(state: &ProviderState, path: &Path) -> Option<(String, PathBuf, PathBuf)> {
    let needle = path_key(path);
    let pending = state
        .pending_renames
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    if let Some(entry) = pending.get(&needle) {
        return Some((needle, entry.source_path.clone(), entry.target_path.clone()));
    }
    pending
        .iter()
        .find(|(_, entry)| path_key(&entry.source_path) == needle)
        .map(|(key, entry)| {
            (
                key.clone(),
                entry.source_path.clone(),
                entry.target_path.clone(),
            )
        })
}

fn remove_pending_rebind(state: &ProviderState, key: &str, file_id: i64) -> bool {
    remove_journal_entry(
        &state.pending_renames,
        &state.rebind_path,
        key,
        |entry| entry.file_id == file_id,
        save_rebinds,
    )
}

fn probe_file_id(path: &Path) -> Result<Option<i64>, std::io::Error> {
    probe_entry_id(path)
}

fn probe_entry_id(path: &Path) -> Result<Option<i64>, std::io::Error> {
    let wide = encode_wide(path.as_os_str());
    // SAFETY: `wide` is a NUL-terminated path that outlives the call, and the result is checked.
    let handle = match unsafe {
        CreateFileW(
            PCWSTR(wide.as_ptr()),
            FILE_READ_ATTRIBUTES.0,
            FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_SHARE_DELETE,
            None,
            OPEN_EXISTING,
            FILE_FLAG_BACKUP_SEMANTICS | FILE_FLAG_OPEN_REPARSE_POINT,
            None,
        )
    } {
        Ok(handle) => handle,
        Err(error) => {
            let code = error.code();
            if code == ERROR_FILE_NOT_FOUND.to_hresult()
                || code == ERROR_PATH_NOT_FOUND.to_hresult()
            {
                return Ok(None);
            }
            return Err(std::io::Error::other(error.to_string()));
        }
    };
    let _guard = HandleGuard(handle);
    read_file_id(handle)
        .map(Some)
        .ok_or_else(|| std::io::Error::other("GetFileInformationByHandle returned no file id"))
}

fn apply_path_rebind(
    path: &Path,
    expected_id: i64,
    identity: &[u8],
    preserve_in_sync: bool,
) -> Result<bool, std::io::Error> {
    let file = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .share_mode((FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_SHARE_DELETE).0)
        .open(path)?;
    let handle = HANDLE(file.as_raw_handle());
    if read_file_id(handle) != Some(expected_id) {
        return Err(std::io::Error::other(
            "NTFS file id changed while applying Cloud Files placeholder rebind",
        ));
    }
    if preserve_in_sync && update_handle_identity(handle, identity, true).is_ok() {
        return Ok(false);
    }
    update_handle_identity(handle, identity, false).map(|()| true)
}

async fn reconcile_rebind(state: &ProviderState, key: &str) -> RebindState {
    let rebind = state
        .pending_renames
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .get(key)
        .cloned();
    let Some(rebind) = rebind else {
        return RebindState::Done { dirty: None };
    };
    let target_id = match probe_file_id(&rebind.target_path) {
        Ok(id) => id,
        Err(error) => {
            eprintln!(
                "warning: deferred Cloud Files target probe for {}: {error}",
                rebind.target_path.display()
            );
            return RebindState::Retry;
        }
    };
    if target_id == Some(rebind.file_id) {
        return reconcile_target(state, key, &rebind).await;
    }
    let source_id = match probe_file_id(&rebind.source_path) {
        Ok(id) => id,
        Err(error) => {
            eprintln!(
                "warning: deferred Cloud Files source probe for {}: {error}",
                rebind.source_path.display()
            );
            return RebindState::Retry;
        }
    };
    if source_id == Some(rebind.file_id) {
        if !rebind.completed {
            return RebindState::Retry;
        }
        return reconcile_source(state, key, &rebind).await;
    }
    if !rebind.completed {
        return RebindState::Retry;
    }
    if remove_pending_rebind(state, key, rebind.file_id) {
        RebindState::Done { dirty: None }
    } else {
        RebindState::Retry
    }
}

async fn reconcile_target(state: &ProviderState, key: &str, rebind: &PendingRebind) -> RebindState {
    let target_identity = match &rebind.phase {
        RenamePhase::LocalPending { target_identity } => target_identity.clone(),
        RenamePhase::DeletePending { target_etag } => {
            if rebind.source_key != rebind.target_key {
                if state.backend.is_read_only() {
                    return RebindState::Retry;
                }
                if let Err(error) = state
                    .backend
                    .delete_matched(&rebind.source_key, &rebind.source_etag)
                    .await
                {
                    eprintln!(
                        "warning: deferred Cloud Files source cleanup for '{}': {error}",
                        rebind.source_key
                    );
                    return RebindState::Retry;
                }
            }
            let Ok(identity) = (FileIdentity {
                is_dir: false,
                key: rebind.target_key.clone(),
                etag: Some(target_etag.clone()),
            })
            .encode() else {
                return RebindState::Retry;
            };
            if !update_rebind_phase(
                state,
                key,
                rebind.file_id,
                RenamePhase::LocalPending {
                    target_identity: identity.clone(),
                },
            ) {
                return RebindState::Retry;
            }
            identity
        }
        RenamePhase::CopyPending => {
            match state.backend.head_object(&rebind.target_key).await {
                Ok(ObjectHead::Missing) => {}
                Ok(ObjectHead::Strong(_) | ObjectHead::Other) => {
                    eprintln!(
                        "warning: ambiguous unowned remote target '{}' during rename replay",
                        rebind.target_key
                    );
                    return RebindState::Retry;
                }
                Err(error) => {
                    eprintln!(
                        "warning: deferred Cloud Files target head for '{}': {error}",
                        rebind.target_key
                    );
                    return RebindState::Retry;
                }
            }
            if state.backend.is_read_only() {
                return RebindState::Retry;
            }
            let target_etag = match state
                .backend
                .copy_create(&rebind.source_key, &rebind.target_key, &rebind.source_etag)
                .await
            {
                CopyOutcome::Created(etag) => etag,
                CopyOutcome::Refused(error) | CopyOutcome::Uncertain(error) => {
                    eprintln!(
                        "warning: deferred Cloud Files target copy for '{}': {error}",
                        rebind.target_key
                    );
                    return RebindState::Retry;
                }
            };
            if !update_rebind_phase(
                state,
                key,
                rebind.file_id,
                RenamePhase::DeletePending {
                    target_etag: target_etag.clone(),
                },
            ) {
                if rebind.source_key != rebind.target_key {
                    let _ = state
                        .backend
                        .delete_matched(&rebind.target_key, &target_etag)
                        .await;
                }
                return RebindState::Retry;
            }
            if rebind.source_key != rebind.target_key
                && let Err(error) = state
                    .backend
                    .delete_matched(&rebind.source_key, &rebind.source_etag)
                    .await
            {
                eprintln!(
                    "warning: deferred Cloud Files source delete for '{}': {error}",
                    rebind.source_key
                );
                return RebindState::Retry;
            }
            let Ok(identity) = (FileIdentity {
                is_dir: false,
                key: rebind.target_key.clone(),
                etag: Some(target_etag),
            })
            .encode() else {
                return RebindState::Retry;
            };
            if !update_rebind_phase(
                state,
                key,
                rebind.file_id,
                RenamePhase::LocalPending {
                    target_identity: identity.clone(),
                },
            ) {
                return RebindState::Retry;
            }
            identity
        }
        RenamePhase::RollbackPending { .. } => {
            eprintln!(
                "warning: Cloud Files rename for '{}' rolled back remotely while local target exists",
                rebind.target_key
            );
            return RebindState::Retry;
        }
    };
    match apply_path_rebind(
        &rebind.target_path,
        rebind.file_id,
        &target_identity,
        rebind.preserve_in_sync,
    ) {
        Ok(dirty) => {
            if !remove_pending_rebind(state, key, rebind.file_id) {
                return RebindState::Retry;
            }
            RebindState::Done {
                dirty: dirty.then(|| rebind.target_path.clone()),
            }
        }
        Err(error) => {
            eprintln!(
                "warning: deferred Cloud Files placeholder rebind for {}: {error}",
                rebind.target_path.display()
            );
            RebindState::Retry
        }
    }
}

async fn reconcile_source(state: &ProviderState, key: &str, rebind: &PendingRebind) -> RebindState {
    if let RenamePhase::RollbackPending {
        target_etag,
        source_identity,
    } = &rebind.phase
    {
        let Some(expected_source) = FileIdentity::decode(source_identity)
            .ok()
            .and_then(|id| id.etag)
        else {
            eprintln!(
                "warning: missing recorded source ETag for rollback replay '{}'",
                rebind.source_key
            );
            return RebindState::Retry;
        };
        if rebind.source_key != rebind.target_key {
            if state.backend.is_read_only() {
                return RebindState::Retry;
            }
            match state.backend.head_object(&rebind.source_key).await {
                Ok(ObjectHead::Strong(ref etag))
                    if etag.trim_matches('"') == expected_source.trim_matches('"') => {}
                Ok(_) => {
                    eprintln!(
                        "warning: restored source '{}' does not match recorded rollback ETag; keeping target '{}'",
                        rebind.source_key, rebind.target_key
                    );
                    return RebindState::Retry;
                }
                Err(error) => {
                    eprintln!(
                        "warning: deferred rollback source verification for '{}': {error}",
                        rebind.source_key
                    );
                    return RebindState::Retry;
                }
            }
            if let Err(error) = state
                .backend
                .delete_matched(&rebind.target_key, target_etag)
                .await
            {
                eprintln!(
                    "warning: deferred Cloud Files rollback cleanup for '{}': {error}",
                    rebind.target_key
                );
                return RebindState::Retry;
            }
        }
        return match apply_path_rebind(
            &rebind.source_path,
            rebind.file_id,
            source_identity,
            rebind.preserve_in_sync,
        ) {
            Ok(dirty) => {
                if !remove_pending_rebind(state, key, rebind.file_id) {
                    return RebindState::Retry;
                }
                RebindState::Done {
                    dirty: dirty.then(|| rebind.source_path.clone()),
                }
            }
            Err(error) => {
                eprintln!(
                    "warning: deferred Cloud Files source rebind for {}: {error}",
                    rebind.source_path.display()
                );
                RebindState::Retry
            }
        };
    }

    if matches!(rebind.phase, RenamePhase::CopyPending) {
        let source_head = match state.backend.head_object(&rebind.source_key).await {
            Ok(head) => head,
            Err(error) => {
                eprintln!(
                    "warning: deferred Cloud Files source head for '{}': {error}",
                    rebind.source_key
                );
                return RebindState::Retry;
            }
        };
        let target_head = if rebind.source_key == rebind.target_key {
            ObjectHead::Missing
        } else {
            match state.backend.head_object(&rebind.target_key).await {
                Ok(head) => head,
                Err(error) => {
                    eprintln!(
                        "warning: deferred Cloud Files target head for '{}': {error}",
                        rebind.target_key
                    );
                    return RebindState::Retry;
                }
            }
        };
        let intact = matches!(
            source_head,
            ObjectHead::Strong(ref etag)
                if etag.trim_matches('"') == rebind.source_etag.trim_matches('"')
        );
        if intact && target_head == ObjectHead::Missing {
            if !remove_pending_rebind(state, key, rebind.file_id) {
                return RebindState::Retry;
            }
            return RebindState::Done {
                dirty: (!rebind.preserve_in_sync).then(|| rebind.source_path.clone()),
            };
        }
        eprintln!(
            "warning: ambiguous unowned remote state for aborted rename '{}' -> '{}'",
            rebind.source_key, rebind.target_key
        );
        return RebindState::Retry;
    }

    let owned_target = match &rebind.phase {
        RenamePhase::DeletePending { target_etag } => Some(target_etag.clone()),
        RenamePhase::LocalPending { target_identity } => FileIdentity::decode(target_identity)
            .ok()
            .and_then(|id| id.etag),
        RenamePhase::CopyPending | RenamePhase::RollbackPending { .. } => None,
    };
    let Some(owned_target) = owned_target else {
        eprintln!(
            "warning: missing recorded target ETag for rename rollback '{}'",
            rebind.source_key
        );
        return RebindState::Retry;
    };

    match state.backend.head_object(&rebind.source_key).await {
        Ok(ObjectHead::Strong(ref etag))
            if etag.trim_matches('"') == rebind.source_etag.trim_matches('"') =>
        {
            if rebind.source_key != rebind.target_key {
                if state.backend.is_read_only() {
                    return RebindState::Retry;
                }
                if let Err(error) = state
                    .backend
                    .delete_matched(&rebind.target_key, &owned_target)
                    .await
                {
                    eprintln!(
                        "warning: deferred Cloud Files orphan copy cleanup for '{}': {error}",
                        rebind.target_key
                    );
                    return RebindState::Retry;
                }
            }
            if !remove_pending_rebind(state, key, rebind.file_id) {
                return RebindState::Retry;
            }
            return RebindState::Done {
                dirty: (!rebind.preserve_in_sync).then(|| rebind.source_path.clone()),
            };
        }
        Ok(ObjectHead::Strong(_) | ObjectHead::Other) => {
            if !matches!(rebind.phase, RenamePhase::DeletePending { .. }) {
                eprintln!(
                    "warning: unexpected remote source '{}' during aborted rename rollback",
                    rebind.source_key
                );
                return RebindState::Retry;
            }
            if rebind.source_key != rebind.target_key {
                if state.backend.is_read_only() {
                    return RebindState::Retry;
                }
                if let Err(error) = state
                    .backend
                    .delete_matched(&rebind.target_key, &owned_target)
                    .await
                {
                    eprintln!(
                        "warning: deferred Cloud Files orphan copy cleanup for '{}': {error}",
                        rebind.target_key
                    );
                    return RebindState::Retry;
                }
            }
            if !rebind.preserve_in_sync {
                eprintln!(
                    "warning: remote source '{}' changed while local file is dirty; keeping conflict pending",
                    rebind.source_key
                );
                return RebindState::Retry;
            }
            if !remove_pending_rebind(state, key, rebind.file_id) {
                return RebindState::Retry;
            }
            return RebindState::Done { dirty: None };
        }
        Ok(ObjectHead::Missing) => {}
        Err(error) => {
            eprintln!(
                "warning: deferred Cloud Files source head for '{}': {error}",
                rebind.source_key
            );
            return RebindState::Retry;
        }
    }

    if state.backend.is_read_only() {
        eprintln!(
            "warning: Cloud Files rename rollback for '{}' requires a read-write mount",
            rebind.source_key
        );
        return RebindState::Retry;
    }
    let restored_etag = match state
        .backend
        .copy_create(&rebind.target_key, &rebind.source_key, &owned_target)
        .await
    {
        CopyOutcome::Created(etag) => etag,
        CopyOutcome::Refused(error) | CopyOutcome::Uncertain(error) => {
            eprintln!(
                "warning: deferred Cloud Files rename rollback for '{}': {error}",
                rebind.source_key
            );
            return RebindState::Retry;
        }
    };
    let Ok(source_identity) = (FileIdentity {
        is_dir: false,
        key: rebind.source_key.clone(),
        etag: Some(restored_etag.clone()),
    })
    .encode() else {
        return RebindState::Retry;
    };
    if !update_rebind_phase(
        state,
        key,
        rebind.file_id,
        RenamePhase::RollbackPending {
            target_etag: owned_target.clone(),
            source_identity: source_identity.clone(),
        },
    ) {
        if rebind.source_key != rebind.target_key {
            let _ = state
                .backend
                .delete_matched(&rebind.source_key, &restored_etag)
                .await;
        }
        return RebindState::Retry;
    }
    if rebind.source_key != rebind.target_key
        && let Err(error) = state
            .backend
            .delete_matched(&rebind.target_key, &owned_target)
            .await
    {
        eprintln!(
            "warning: deferred Cloud Files rollback target cleanup for '{}': {error}",
            rebind.target_key
        );
        return RebindState::Retry;
    }
    match apply_path_rebind(
        &rebind.source_path,
        rebind.file_id,
        &source_identity,
        rebind.preserve_in_sync,
    ) {
        Ok(dirty) => {
            if !remove_pending_rebind(state, key, rebind.file_id) {
                return RebindState::Retry;
            }
            RebindState::Done {
                dirty: dirty.then(|| rebind.source_path.clone()),
            }
        }
        Err(error) => {
            eprintln!(
                "warning: deferred Cloud Files source rebind for {}: {error}",
                rebind.source_path.display()
            );
            RebindState::Retry
        }
    }
}

// SAFETY: only Cloud Files calls this, with `info` and CLOSE_COMPLETION `params` valid for the
// call and the leaked `CallbackGate` as its context.
unsafe extern "system" fn on_close_file(
    info: *const CF_CALLBACK_INFO,
    params: *const CF_CALLBACK_PARAMETERS,
) {
    // SAFETY: `info` and `params` are valid for this callback, `params` holds the CloseCompletion
    // member, and the state is the callback's own reference from the gate.
    let _ = std::panic::catch_unwind(|| unsafe {
        let Some(entered) = callback_state(info) else {
            return;
        };
        let state: &ProviderState = &entered;
        let info_ref = &*info;
        if state.backend.is_read_only() {
            return;
        }
        if (*params)
            .Anonymous
            .CloseCompletion
            .Flags
            .contains(CF_CALLBACK_CLOSE_COMPLETION_FLAG_DELETED)
        {
            return;
        }
        let local_path = full_path(info_ref);
        for failed in state.runtime.block_on(sync_local_file(state, &local_path)) {
            let _ = state.retry_sender.send(failed);
        }
    });
}

/// Reconciles any pending rename or delete journal for `local_path`, then uploads dirty bytes.
/// Returns any local paths that still need a later retry.
async fn sync_local_file(state: &ProviderState, local_path: &Path) -> Vec<PathBuf> {
    let mut failed = Vec::new();
    if let Some(delete_key) = find_delete_path(state, local_path) {
        let _lock = path_lock(state, local_path).lock_owned().await;
        if !reconcile_delete(state, &delete_key).await {
            return vec![local_path.to_path_buf()];
        }
    }
    if let Some((rebind_key, source_path, target_path)) = find_rebind_path(state, local_path) {
        let _locks = lock_paths(state, &source_path, &target_path).await;
        match reconcile_rebind(state, &rebind_key).await {
            RebindState::Retry => return vec![local_path.to_path_buf()],
            RebindState::Done { dirty } => {
                drop(_locks);
                if let Some(dirty_path) = dirty
                    && path_key(&dirty_path) != path_key(local_path)
                    && !state.backend.is_read_only()
                    && !sync_plain_file(state, &dirty_path).await
                {
                    failed.push(dirty_path);
                }
            }
        }
    }
    if !sync_plain_file(state, local_path).await {
        failed.push(local_path.to_path_buf());
    }
    failed
}

fn pending_upload_paths(state: &ProviderState) -> Vec<PathBuf> {
    state
        .pending_uploads
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .values()
        .map(|entry| entry.path.clone())
        .collect()
}

fn pending_upload_count(state: &ProviderState) -> usize {
    state
        .pending_uploads
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .len()
}

fn has_pending_path(state: &ProviderState, path: &Path) -> bool {
    if find_rebind_path(state, path).is_some()
        || find_delete_path(state, path).is_some()
        || has_pending_refresh(state, path)
    {
        return true;
    }
    let needle = path_key(path);
    state
        .pending_uploads
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .contains_key(&needle)
}

fn has_pending_child(state: &ProviderState, dir_path: &Path) -> bool {
    let dir_key = path_key(dir_path);
    let prefix = format!("{dir_key}\\");
    let matches = |candidate: &Path| {
        let key = path_key(candidate);
        key == dir_key || key.starts_with(&prefix)
    };
    let in_renames = state
        .pending_renames
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .values()
        .any(|entry| matches(&entry.source_path) || matches(&entry.target_path));
    if in_renames {
        return true;
    }
    let in_deletes = state
        .pending_deletes
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .values()
        .any(|entry| matches(&entry.path));
    if in_deletes {
        return true;
    }
    let in_refreshes = state
        .pending_refreshes
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .values()
        .any(|entry| matches(&entry.path));
    if in_refreshes {
        return true;
    }
    state
        .pending_uploads
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .values()
        .any(|entry| matches(&entry.path))
}

fn record_pending_upload(state: &ProviderState, key: &str, entry: PendingUpload) -> bool {
    insert_journal_entry(
        &state.pending_uploads,
        &state.upload_path,
        key,
        entry,
        save_uploads,
    )
}

fn drop_pending_upload(state: &ProviderState, key: &str, file_id: i64) -> bool {
    remove_journal_entry(
        &state.pending_uploads,
        &state.upload_path,
        key,
        |entry| entry.file_id == file_id,
        save_uploads,
    )
}

fn finish_upload_entry(
    state: &ProviderState,
    entry_key: &str,
    file_id: i64,
    stage_path: Option<&Path>,
) -> bool {
    if drop_pending_upload(state, entry_key, file_id) {
        if let Some(path) = stage_path {
            let _ = std::fs::remove_file(path);
        }
        true
    } else {
        false
    }
}

fn settle_committed_upload(
    state: &ProviderState,
    spec: &InFlightSpec<'_>,
    etag: String,
) -> InFlightCheck {
    if record_pending_upload(
        state,
        spec.entry_key,
        PendingUpload {
            path: spec.local_path.to_path_buf(),
            key: spec.key.to_string(),
            file_id: spec.file_id,
            phase: UploadPhase::Committed { etag: etag.clone() },
        },
    ) && let Some(path) = spec.stage_path
    {
        let _ = std::fs::remove_file(path);
    }
    let already_placeholder = match inspect_placeholder(spec.local_path) {
        Ok(PlaceholderKind::Missing) => {
            let _ = finish_upload_entry(state, spec.entry_key, spec.file_id, spec.stage_path);
            return InFlightCheck::Synced;
        }
        Ok(PlaceholderKind::Regular) => false,
        Ok(PlaceholderKind::InSync(_) | PlaceholderKind::Dirty(_)) => true,
        Err(_) => return InFlightCheck::Retry,
    };
    let Ok(identity) = (FileIdentity {
        is_dir: false,
        key: spec.key.to_string(),
        etag: Some(etag.clone()),
    })
    .encode() else {
        return InFlightCheck::Retry;
    };
    if let Ok(snapshot) = capture_snapshot(spec.local_path, None)
        && snapshot.file_id == spec.file_id
        && snapshot.md5_etag == etag
        && snapshot.size == spec.size
        && mark_synced_unchanged(spec.local_path, &snapshot, &identity, already_placeholder)
    {
        record_regular_ancestors(state, spec.local_path);
        return if finish_upload_entry(state, spec.entry_key, spec.file_id, spec.stage_path) {
            InFlightCheck::Synced
        } else {
            InFlightCheck::Retry
        };
    }
    let _ = advance_dirty_tag(
        spec.local_path,
        spec.file_id,
        &identity,
        already_placeholder,
    );
    record_regular_ancestors(state, spec.local_path);
    InFlightCheck::Continue(Some(etag))
}

async fn resolve_upload_conflict(state: &ProviderState, spec: &InFlightSpec<'_>) -> InFlightCheck {
    match state.backend.head_meta(spec.key).await {
        Err(error) => {
            eprintln!(
                "warning: Cloud Files conflict probe failed for '{}': {error}",
                spec.key
            );
            InFlightCheck::Retry
        }
        Ok(ObjectMeta::Strong {
            etag,
            size: remote_size,
        }) if etag == spec.expected_etag && remote_size == spec.size => {
            settle_committed_upload(state, spec, etag)
        }
        Ok(_) => {
            let _ = finish_upload_entry(state, spec.entry_key, spec.file_id, spec.stage_path);
            eprintln!(
                "warning: Cloud Files upload conflict for '{}' (remote changed concurrently)",
                spec.key
            );
            InFlightCheck::Retry
        }
    }
}

async fn replay_inflight_stage(
    state: &ProviderState,
    spec: &InFlightSpec<'_>,
    stage_path: &Path,
) -> InFlightCheck {
    let condition = match spec.base_etag {
        Some(etag) => PutPrecondition::IfMatch(etag.to_string()),
        None => PutPrecondition::IfNoneMatch,
    };
    match state
        .backend
        .upload_file(spec.key, stage_path, condition)
        .await
    {
        UploadOutcome::Uploaded(etag) => settle_committed_upload(state, spec, etag),
        UploadOutcome::Conflict(_) => resolve_upload_conflict(state, spec).await,
        UploadOutcome::Failed(error) => {
            eprintln!(
                "warning: Cloud Files staged upload retry failed for '{}': {error}",
                spec.key
            );
            InFlightCheck::Retry
        }
    }
}

async fn reconcile_inflight_upload(
    state: &ProviderState,
    spec: &InFlightSpec<'_>,
) -> InFlightCheck {
    let meta = match state.backend.head_meta(spec.key).await {
        Ok(meta) => meta,
        Err(error) => {
            eprintln!(
                "warning: Cloud Files in-flight upload probe failed for '{}': {error}",
                spec.key
            );
            return InFlightCheck::Retry;
        }
    };
    let base_unchanged = match meta {
        ObjectMeta::Strong {
            etag,
            size: remote_size,
        } if etag == spec.expected_etag && remote_size == spec.size => {
            return settle_committed_upload(state, spec, etag);
        }
        ObjectMeta::Missing => spec.base_etag.is_none(),
        ObjectMeta::Strong { etag, .. } => spec.base_etag == Some(etag.as_str()),
        ObjectMeta::Other => false,
    };
    if base_unchanged {
        if let Some(stage_path) = spec.stage_path
            && std::fs::metadata(stage_path).is_ok_and(|meta| meta.len() == spec.size)
        {
            return replay_inflight_stage(state, spec, stage_path).await;
        }
        if let Ok(snapshot) = capture_snapshot(spec.local_path, None)
            && snapshot.file_id == spec.file_id
            && snapshot.md5_etag == spec.expected_etag
            && snapshot.size == spec.size
        {
            let _ = finish_upload_entry(state, spec.entry_key, spec.file_id, spec.stage_path);
            return InFlightCheck::Continue(None);
        }
        return InFlightCheck::Retry;
    }
    let _ = finish_upload_entry(state, spec.entry_key, spec.file_id, spec.stage_path);
    eprintln!(
        "warning: Cloud Files upload conflict for '{}' (remote changed before uncertain PUT resolved)",
        spec.key
    );
    InFlightCheck::Retry
}

/// Uploads one dirty local file from a consistent non-write-shared snapshot under a per-path lock,
/// enforcing `If-Match` for existing placeholders and `If-None-Match: *` for new regular files.
async fn sync_plain_file(state: &ProviderState, local_path: &Path) -> bool {
    let _guard = path_lock(state, local_path).lock_owned().await;
    if state.backend.is_read_only() {
        return true;
    }
    if has_pending_refresh(state, local_path) {
        return false;
    }
    let entry_key = path_key(local_path);
    let metadata = match std::fs::symlink_metadata(local_path) {
        Ok(metadata) => metadata,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            let stale = state
                .pending_uploads
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .get(&entry_key)
                .cloned();
            if let Some(entry) = stale {
                let stage = match &entry.phase {
                    UploadPhase::InFlight { stage_path, .. } => stage_path.as_deref(),
                    UploadPhase::Committed { .. } => None,
                };
                let _ = finish_upload_entry(state, &entry_key, entry.file_id, stage);
            }
            return true;
        }
        Err(error) => {
            eprintln!(
                "warning: Cloud Files metadata read failed for {}: {error}",
                local_path.display()
            );
            return false;
        }
    };
    if metadata.file_type().is_symlink() || !metadata.is_file() {
        return true;
    }
    let Some(relative_target) = relative_to_root(&state.sync_root, local_path) else {
        return true;
    };
    let Ok(key) = object_key(state.backend.prefix(), &relative_target) else {
        return true;
    };
    let current_id = match probe_entry_id(local_path) {
        Ok(Some(id)) => id,
        Ok(None) => return true,
        Err(error) => {
            eprintln!(
                "warning: Cloud Files file ID probe deferred for {}: {error}",
                local_path.display()
            );
            return false;
        }
    };
    let pending_upload = state
        .pending_uploads
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .get(&entry_key)
        .cloned();
    let carried_etag = match pending_upload {
        Some(entry) if entry.file_id == current_id && entry.key == key => match entry.phase {
            UploadPhase::Committed { etag } => Some(etag),
            UploadPhase::InFlight {
                base_etag,
                expected_etag,
                size,
                stage_path,
            } => {
                let spec = InFlightSpec {
                    entry_key: &entry_key,
                    local_path,
                    key: &key,
                    file_id: current_id,
                    base_etag: base_etag.as_deref(),
                    expected_etag: &expected_etag,
                    size,
                    stage_path: stage_path.as_deref(),
                };
                match reconcile_inflight_upload(state, &spec).await {
                    InFlightCheck::Continue(etag) => etag,
                    InFlightCheck::Synced => return true,
                    InFlightCheck::Retry => return false,
                }
            }
        },
        Some(entry) => {
            let stage = match &entry.phase {
                UploadPhase::InFlight { stage_path, .. } => stage_path.as_deref(),
                UploadPhase::Committed { .. } => None,
            };
            let _ = finish_upload_entry(state, &entry_key, entry.file_id, stage);
            None
        }
        None => None,
    };
    let (already_placeholder, condition) = match inspect_placeholder(local_path) {
        Ok(PlaceholderKind::Missing) => return true,
        Ok(PlaceholderKind::InSync(identity)) => {
            if let Some(etag) = carried_etag.as_deref()
                && identity
                    .as_ref()
                    .and_then(|id| id.etag.as_deref())
                    .is_some_and(|current| current == etag)
            {
                return drop_pending_upload(state, &entry_key, current_id);
            }
            if carried_etag.is_none() {
                return true;
            }
            let Some(etag) = carried_etag else {
                return true;
            };
            (true, PutPrecondition::IfMatch(etag))
        }
        Ok(PlaceholderKind::Dirty(Some(identity))) => {
            if !binding_matches(&identity, state.backend.prefix(), &relative_target) {
                eprintln!(
                    "warning: Cloud Files placeholder identity mismatch for {}; skipping upload",
                    local_path.display()
                );
                return false;
            }
            let Some(etag) = carried_etag.or(identity.etag) else {
                eprintln!(
                    "warning: Cloud Files placeholder missing recorded ETag for {}; skipping upload",
                    local_path.display()
                );
                return false;
            };
            (true, PutPrecondition::IfMatch(etag))
        }
        Ok(PlaceholderKind::Dirty(None)) => {
            if let Some(etag) = carried_etag {
                (true, PutPrecondition::IfMatch(etag))
            } else {
                eprintln!(
                    "warning: Cloud Files placeholder identity unreadable for {}; skipping upload",
                    local_path.display()
                );
                return false;
            }
        }
        Ok(PlaceholderKind::Regular) => match carried_etag {
            Some(etag) => (false, PutPrecondition::IfMatch(etag)),
            None => (false, PutPrecondition::IfNoneMatch),
        },
        Err(error) => {
            eprintln!(
                "warning: Cloud Files placeholder probe deferred for {}: {error}",
                local_path.display()
            );
            return false;
        }
    };
    let stage_path = upload_stage_path(&state.state_dir, &state.root_id, &entry_key);
    let snapshot = match capture_snapshot(local_path, Some(&stage_path)) {
        Ok(snapshot) => snapshot,
        Err(error) => {
            let _ = std::fs::remove_file(&stage_path);
            eprintln!("warning: Cloud Files snapshot deferred for '{key}': {error}");
            return false;
        }
    };
    if snapshot.file_id != current_id {
        let _ = std::fs::remove_file(&stage_path);
        return false;
    }
    let base_etag = match &condition {
        PutPrecondition::IfNoneMatch => None,
        PutPrecondition::IfMatch(etag) => Some(etag.clone()),
    };
    // Persist the staged snapshot, MD5 ETag and precondition before sending so an uncertain
    // network drop can settle this exact attempt under its original guard before newer saves.
    if !record_pending_upload(
        state,
        &entry_key,
        PendingUpload {
            path: local_path.to_path_buf(),
            key: key.clone(),
            file_id: snapshot.file_id,
            phase: UploadPhase::InFlight {
                base_etag: base_etag.clone(),
                expected_etag: snapshot.md5_etag.clone(),
                size: snapshot.size,
                stage_path: Some(stage_path.clone()),
            },
        },
    ) {
        let _ = std::fs::remove_file(&stage_path);
        return false;
    }
    let new_etag = match state
        .backend
        .upload_file(&key, &stage_path, condition)
        .await
    {
        UploadOutcome::Uploaded(etag) => etag,
        UploadOutcome::Conflict(_) => {
            let spec = InFlightSpec {
                entry_key: &entry_key,
                local_path,
                key: &key,
                file_id: snapshot.file_id,
                base_etag: base_etag.as_deref(),
                expected_etag: &snapshot.md5_etag,
                size: snapshot.size,
                stage_path: Some(&stage_path),
            };
            return matches!(
                resolve_upload_conflict(state, &spec).await,
                InFlightCheck::Synced
            );
        }
        UploadOutcome::Failed(error) => {
            eprintln!("warning: Cloud Files upload failed for '{key}': {error}");
            return false;
        }
    };
    if record_pending_upload(
        state,
        &entry_key,
        PendingUpload {
            path: local_path.to_path_buf(),
            key: key.clone(),
            file_id: snapshot.file_id,
            phase: UploadPhase::Committed {
                etag: new_etag.clone(),
            },
        },
    ) {
        let _ = std::fs::remove_file(&stage_path);
    }
    let Ok(identity) = (FileIdentity {
        is_dir: false,
        key: key.clone(),
        etag: Some(new_etag),
    })
    .encode() else {
        return false;
    };
    if mark_synced_unchanged(local_path, &snapshot, &identity, already_placeholder) {
        record_regular_ancestors(state, local_path);
        return finish_upload_entry(state, &entry_key, snapshot.file_id, Some(&stage_path));
    }
    // A second save landed while the PUT was in flight: advance the placeholder's ETag without
    // marking it in-sync so the retry uploads the newer local bytes under `If-Match(new_etag)`.
    if advance_dirty_tag(local_path, snapshot.file_id, &identity, already_placeholder) {
        record_regular_ancestors(state, local_path);
        let _ = finish_upload_entry(state, &entry_key, snapshot.file_id, Some(&stage_path));
    }
    false
}

fn capture_snapshot(
    local_path: &Path,
    stage_dest: Option<&Path>,
) -> std::io::Result<LocalSnapshot> {
    let mut source = std::fs::OpenOptions::new()
        .read(true)
        .share_mode(FILE_SHARE_READ.0)
        .open(local_path)?;
    let handle = HANDLE(source.as_raw_handle());
    let file_id = read_file_id(handle)
        .ok_or_else(|| std::io::Error::other("could not read NTFS file ID for upload snapshot"))?;
    let usn = read_file_usn(handle);
    let metadata = source.metadata()?;
    let modified = metadata.modified().ok();
    let mut staged = match stage_dest {
        Some(dest) => {
            let parent = dest.parent().unwrap_or_else(|| Path::new("."));
            std::fs::create_dir_all(parent)?;
            Some((NamedTempFile::new_in(parent)?, dest))
        }
        None => None,
    };
    let mut hasher = md5::Context::new();
    let mut buffer = [0u8; 64 * 1024];
    let mut size = 0u64;
    loop {
        let read = source.read(&mut buffer)?;
        if read == 0 {
            break;
        }
        hasher.consume(&buffer[..read]);
        if let Some((temp, _)) = staged.as_mut() {
            temp.as_file_mut().write_all(&buffer[..read])?;
        }
        size = size.saturating_add(read as u64);
    }
    if let Some((mut temp, dest)) = staged {
        temp.as_file_mut().flush()?;
        temp.as_file().sync_all()?;
        temp.persist(dest).map_err(|error| error.error)?;
    }
    let md5_etag = format!("\"{:x}\"", hasher.finalize());
    Ok(LocalSnapshot {
        file_id,
        usn,
        size,
        modified,
        md5_etag,
    })
}

fn advance_dirty_tag(
    local_path: &Path,
    expected_id: i64,
    identity: &[u8],
    already_placeholder: bool,
) -> bool {
    let wide = encode_wide(local_path.as_os_str());
    // SAFETY: `wide` is a NUL-terminated path that outlives the call, and the result is checked.
    let Ok(handle) = (unsafe {
        CreateFileW(
            PCWSTR(wide.as_ptr()),
            (FILE_READ_ATTRIBUTES | FILE_WRITE_ATTRIBUTES).0,
            FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_SHARE_DELETE,
            None,
            OPEN_EXISTING,
            FILE_FLAG_OPEN_REPARSE_POINT,
            None,
        )
    }) else {
        return false;
    };
    let _guard = HandleGuard(handle);
    if read_file_id(handle) != Some(expected_id) {
        return false;
    }
    let result = if already_placeholder {
        // SAFETY: `_guard` keeps `handle` open across the call and `identity` is a borrowed slice.
        unsafe {
            CfUpdatePlaceholder(
                handle,
                None,
                Some(identity.as_ptr().cast()),
                identity.len() as u32,
                None,
                CF_UPDATE_FLAG_NONE,
                None,
                None,
            )
        }
    } else {
        // SAFETY: `_guard` keeps `handle` open across the call and `identity` is a borrowed slice.
        unsafe {
            CfConvertToPlaceholder(
                handle,
                Some(identity.as_ptr().cast()),
                identity.len() as u32,
                CF_CONVERT_FLAG_NONE,
                None,
                None,
            )
        }
    };
    result.is_ok()
}

fn mark_synced_unchanged(
    local_path: &Path,
    snapshot: &LocalSnapshot,
    identity: &[u8],
    already_placeholder: bool,
) -> bool {
    let Ok(file) = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .share_mode(FILE_SHARE_READ.0)
        .open(local_path)
    else {
        return false;
    };
    let handle = HANDLE(file.as_raw_handle());
    if read_file_id(handle) != Some(snapshot.file_id) {
        return false;
    }
    let current_usn = read_file_usn(handle);
    if snapshot.usn != 0 {
        if current_usn != snapshot.usn {
            return false;
        }
    } else {
        let Ok(metadata) = file.metadata() else {
            return false;
        };
        if current_usn != 0
            || metadata.len() != snapshot.size
            || metadata.modified().ok() != snapshot.modified
        {
            return false;
        }
    }
    let mut expected_usn = snapshot.usn;
    let usn_guard = (snapshot.usn != 0).then_some(&mut expected_usn as *mut i64);
    let result = if already_placeholder {
        // SAFETY: `file` keeps `handle` open, and `identity` and the `expected_usn` that
        // `usn_guard` points to outlive the call.
        unsafe {
            CfUpdatePlaceholder(
                handle,
                None,
                Some(identity.as_ptr().cast()),
                identity.len() as u32,
                None,
                CF_UPDATE_FLAG_MARK_IN_SYNC,
                usn_guard,
                None,
            )
        }
    } else {
        // SAFETY: `file` keeps `handle` open, and `identity` and the `expected_usn` that
        // `usn_guard` points to outlive the call.
        unsafe {
            CfConvertToPlaceholder(
                handle,
                Some(identity.as_ptr().cast()),
                identity.len() as u32,
                CF_CONVERT_FLAG_MARK_IN_SYNC,
                usn_guard,
                None,
            )
        }
    };
    result.is_ok()
}

fn update_handle_identity(
    handle: HANDLE,
    identity: &[u8],
    verify_in_sync: bool,
) -> std::io::Result<()> {
    let flags = if verify_in_sync {
        CF_UPDATE_FLAG_VERIFY_IN_SYNC | CF_UPDATE_FLAG_MARK_IN_SYNC
    } else {
        CF_UPDATE_FLAG_NONE
    };
    // SAFETY: the caller keeps `handle` open across the call and `identity` is a borrowed slice.
    unsafe {
        CfUpdatePlaceholder(
            handle,
            None,
            Some(identity.as_ptr().cast()),
            identity.len() as u32,
            None,
            flags,
            None,
            None,
        )
    }
    .map_err(|error| std::io::Error::other(error.to_string()))
}

fn read_file_id(handle: HANDLE) -> Option<i64> {
    // SAFETY: BY_HANDLE_FILE_INFORMATION holds only integers and FILETIMEs; zero is valid.
    let mut info: BY_HANDLE_FILE_INFORMATION = unsafe { zeroed() };
    // SAFETY: the caller keeps `handle` open and `info` is a live, writable struct of this type.
    let ok = unsafe { GetFileInformationByHandle(handle, &mut info) };
    ok.ok()
        .map(|()| ((u64::from(info.nFileIndexHigh) << 32) | u64::from(info.nFileIndexLow)) as i64)
}

fn read_file_usn(handle: HANDLE) -> i64 {
    let mut buffer = UsnBuffer([0; 1024]);
    let mut returned = 0u32;
    // SAFETY: the pointer and length describe `buffer`, which outlives this synchronous call; it is
    // 8-byte aligned because this METHOD_NEITHER code hands the pointer to NTFS without a copy.
    let ok = unsafe {
        DeviceIoControl(
            handle,
            FSCTL_READ_FILE_USN_DATA,
            None,
            0,
            Some(buffer.0.as_mut_ptr().cast()),
            buffer.0.len() as u32,
            Some(&mut returned),
            None,
        )
    };
    if ok.is_err() {
        return 0;
    }
    let written = buffer.0.get(..returned as usize).unwrap_or_default();
    record_usn(written).unwrap_or(0)
}

// SAFETY: callers pass the `info` of a running callback.
unsafe fn callback_state(info: *const CF_CALLBACK_INFO) -> Option<Arc<ProviderState>> {
    if info.is_null() {
        return None;
    }
    // SAFETY: `info` is non-null, and the caller guarantees it points to a live CF_CALLBACK_INFO.
    let ptr = unsafe { (*info).CallbackContext } as *const CallbackGate;
    if ptr.is_null() {
        None
    } else {
        // SAFETY: the context is the leaked `CallbackGate`, never freed or mutably borrowed.
        unsafe { &*ptr }.enter()
    }
}

// SAFETY: callers pass the `info` of a running callback, whose identity buffer lives until return.
unsafe fn decode_identity(info: &CF_CALLBACK_INFO) -> Result<FileIdentity, CliError> {
    if info.FileIdentity.is_null() || info.FileIdentityLength == 0 {
        return Err(CliError::usage("empty Cloud Files identity"));
    }
    // SAFETY: Cloud Files keeps `FileIdentityLength` bytes at the non-null `FileIdentity` valid
    // for the whole callback.
    let slice = unsafe {
        std::slice::from_raw_parts(
            info.FileIdentity.cast::<u8>(),
            info.FileIdentityLength as usize,
        )
    };
    FileIdentity::decode(slice)
}

// SAFETY: callers pass the `info` of a running callback, as `decode_identity` and `full_path` need.
unsafe fn relative_dir(state: &ProviderState, info: &CF_CALLBACK_INFO) -> String {
    // SAFETY: `info` is the live info of a running callback, so its identity bytes stay valid
    // for the whole callback.
    if let Ok(id) = unsafe { decode_identity(info) } {
        let base = state.backend.prefix();
        if let Some(rest) = id.key.strip_prefix(base) {
            return rest.trim_matches('/').to_string();
        }
    }
    // SAFETY: `info` is the live info of a running callback, so its NUL-terminated path
    // strings stay valid for the whole callback.
    let path = unsafe { full_path(info) };
    relative_to_root(&state.sync_root, &path).unwrap_or_default()
}

// SAFETY: callers pass the `info` of a running callback, whose path strings live until return.
unsafe fn full_path(info: &CF_CALLBACK_INFO) -> PathBuf {
    // SAFETY: `VolumeDosName` is null or a NUL-terminated string that lives for the callback.
    let volume = unsafe { read_pcwstr(info.VolumeDosName) };
    // SAFETY: `NormalizedPath` is null or a NUL-terminated string that lives for the callback.
    let normalized = unsafe { read_pcwstr(info.NormalizedPath) };
    PathBuf::from(format!("{volume}{normalized}"))
}

// SAFETY: callers pass null or a NUL-terminated UTF-16 string that lives across the call.
unsafe fn read_pcwstr(ptr: PCWSTR) -> String {
    if ptr.0.is_null() {
        return String::new();
    }
    // SAFETY: `ptr` is non-null, and the caller guarantees it is NUL-terminated and alive.
    unsafe { ptr.to_string() }.unwrap_or_default()
}

fn operation_info(info: &CF_CALLBACK_INFO, kind: CF_OPERATION_TYPE) -> CF_OPERATION_INFO {
    CF_OPERATION_INFO {
        StructSize: size_of::<CF_OPERATION_INFO>() as u32,
        Type: kind,
        ConnectionKey: info.ConnectionKey,
        TransferKey: info.TransferKey,
        CorrelationVector: info.CorrelationVector,
        SyncStatus: std::ptr::null(),
        RequestKey: info.RequestKey,
    }
}

fn param_size<T>() -> u32 {
    (offset_of!(CF_OPERATION_PARAMETERS, Anonymous) + size_of::<T>()) as u32
}

// SAFETY: callers pass the `info` of a running FETCH_PLACEHOLDERS callback and entries whose
// name and identity buffers outlive the call.
unsafe fn complete_placeholders(
    info: &CF_CALLBACK_INFO,
    entries: &mut [CF_PLACEHOLDER_CREATE_INFO],
    status: NTSTATUS,
) -> bool {
    let header = operation_info(info, CF_OPERATION_TYPE_TRANSFER_PLACEHOLDERS);
    let flags = if status == STATUS_SUCCESS {
        CF_OPERATION_TRANSFER_PLACEHOLDERS_FLAG_DISABLE_ON_DEMAND_POPULATION
    } else {
        CF_OPERATION_TRANSFER_PLACEHOLDERS_FLAG_NONE
    };
    let mut parameters = CF_OPERATION_PARAMETERS {
        ParamSize: param_size::<CF_OPERATION_PARAMETERS_0_4>(),
        Anonymous: CF_OPERATION_PARAMETERS_0 {
            TransferPlaceholders: CF_OPERATION_PARAMETERS_0_4 {
                Flags: flags,
                CompletionStatus: status,
                PlaceholderTotalCount: entries.len() as i64,
                PlaceholderArray: if entries.is_empty() {
                    std::ptr::null_mut()
                } else {
                    entries.as_mut_ptr()
                },
                PlaceholderCount: entries.len() as u32,
                EntriesProcessed: 0,
            },
        },
    };
    // SAFETY: the TRANSFER_PLACEHOLDERS type, member and ParamSize agree, and `entries` with its
    // name and identity buffers outlives this synchronous call.
    if let Err(error) = unsafe { CfExecute(&header, &mut parameters) } {
        eprintln!("warning: CfExecute(TRANSFER_PLACEHOLDERS) failed: {error}");
        return false;
    }
    status == STATUS_SUCCESS
}

// SAFETY: callers pass the `info` of a running FETCH_DATA callback.
unsafe fn transfer_chunk(
    info: &CF_CALLBACK_INFO,
    data: &[u8],
    offset: u64,
    length: u64,
    status: NTSTATUS,
) -> bool {
    let header = operation_info(info, CF_OPERATION_TYPE_TRANSFER_DATA);
    let mut parameters = CF_OPERATION_PARAMETERS {
        ParamSize: param_size::<CF_OPERATION_PARAMETERS_0_0>(),
        Anonymous: CF_OPERATION_PARAMETERS_0 {
            TransferData: CF_OPERATION_PARAMETERS_0_0 {
                Flags: CF_OPERATION_TRANSFER_DATA_FLAG_NONE,
                CompletionStatus: status,
                Buffer: if data.is_empty() {
                    std::ptr::null()
                } else {
                    data.as_ptr().cast()
                },
                Offset: offset as i64,
                Length: length as i64,
            },
        },
    };
    // SAFETY: the TRANSFER_DATA type, member and ParamSize agree; on success `data` holds `length`
    // bytes (the fetch arm checks it) and outlives this synchronous call.
    if let Err(error) = unsafe { CfExecute(&header, &mut parameters) } {
        eprintln!("warning: CfExecute(TRANSFER_DATA) failed: {error}");
        return false;
    }
    true
}

// SAFETY: callers pass the `info` of a running callback of the kind that `kind` acknowledges.
unsafe fn ack_operation(info: &CF_CALLBACK_INFO, kind: AckKind, status: NTSTATUS) -> bool {
    let (op_type, size, anonymous, label) = match kind {
        AckKind::Delete => (
            CF_OPERATION_TYPE_ACK_DELETE,
            param_size::<CF_OPERATION_PARAMETERS_0_7>(),
            CF_OPERATION_PARAMETERS_0 {
                AckDelete: CF_OPERATION_PARAMETERS_0_7 {
                    Flags: CF_OPERATION_ACK_DELETE_FLAG_NONE,
                    CompletionStatus: status,
                },
            },
            "ACK_DELETE",
        ),
        AckKind::Rename => (
            CF_OPERATION_TYPE_ACK_RENAME,
            param_size::<CF_OPERATION_PARAMETERS_0_6>(),
            CF_OPERATION_PARAMETERS_0 {
                AckRename: CF_OPERATION_PARAMETERS_0_6 {
                    Flags: CF_OPERATION_ACK_RENAME_FLAG_NONE,
                    CompletionStatus: status,
                },
            },
            "ACK_RENAME",
        ),
    };
    let header = operation_info(info, op_type);
    let mut parameters = CF_OPERATION_PARAMETERS {
        ParamSize: size,
        Anonymous: anonymous,
    };
    // SAFETY: each `kind` arm pairs its ACK type with its own union member and ParamSize, and
    // both locals outlive this synchronous call.
    if let Err(error) = unsafe { CfExecute(&header, &mut parameters) } {
        eprintln!("warning: CfExecute({label}) failed: {error}");
        return false;
    }
    true
}

// SAFETY: callers pass the `info` of a running NOTIFY_DELETE callback.
unsafe fn ack_delete(info: &CF_CALLBACK_INFO, status: NTSTATUS) -> bool {
    // SAFETY: `info` belongs to a live NOTIFY_DELETE request that waits for this ACK_DELETE.
    unsafe { ack_operation(info, AckKind::Delete, status) }
}

// SAFETY: callers pass the `info` of a running NOTIFY_RENAME callback.
unsafe fn ack_rename(info: &CF_CALLBACK_INFO, status: NTSTATUS) -> bool {
    // SAFETY: `info` belongs to a live NOTIFY_RENAME request that waits for this ACK_RENAME.
    unsafe { ack_operation(info, AckKind::Rename, status) }
}

// SAFETY: callers pass the `info` and `params` that Cloud Files gave a running callback of the
// request type `kind`; an extra answer after an earlier one is expected to fail and is only logged.
unsafe fn fail_request(
    info: *const CF_CALLBACK_INFO,
    params: *const CF_CALLBACK_PARAMETERS,
    kind: Request,
) {
    if info.is_null() {
        return;
    }
    // SAFETY: `info` is non-null and valid for the running callback.
    let info = unsafe { &*info };
    let failed = STATUS_CLOUD_FILE_UNSUCCESSFUL;
    // A panic while printing must not leave the extern callback, where Rust aborts the process.
    let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| match kind {
        // SAFETY: `info` is a running FETCH_PLACEHOLDERS request and the empty list has no buffers.
        Request::Placeholders => unsafe { complete_placeholders(info, &mut [], failed) },
        Request::Data if params.is_null() => false,
        Request::Data => {
            // SAFETY: `params` is non-null and holds the FetchData member of this request.
            let fetch = unsafe { (*params).Anonymous.FetchData };
            let offset = fetch.RequiredFileOffset.max(0) as u64;
            let length = fetch.RequiredLength.max(0) as u64;
            // SAFETY: `info` is a running FETCH_DATA request and a failure carries no buffer.
            unsafe { transfer_chunk(info, &[], offset, length, failed) }
        }
        // SAFETY: `info` belongs to a live NOTIFY_DELETE request that waits for an ACK_DELETE.
        Request::Delete => unsafe { ack_delete(info, failed) },
        // SAFETY: `info` belongs to a live NOTIFY_RENAME request that waits for an ACK_RENAME.
        Request::Rename => unsafe { ack_rename(info, failed) },
    }));
}

fn probe_sync_root(root_wide: &[u16], expected: &[u8]) -> Result<RootProbe, CliError> {
    let bytes = size_of::<CF_SYNC_ROOT_STANDARD_INFO>() + MAX_ROOT_IDENTITY;
    let words = bytes.div_ceil(size_of::<u64>());
    let mut buffer = vec![0u64; words];
    let capacity = buffer.len() * size_of::<u64>();
    let mut returned = 0u32;
    // SAFETY: `root_wide` is NUL-terminated, and the pointer and capacity describe `buffer`, which
    // outlives the call.
    let status = unsafe {
        CfGetSyncRootInfoByPath(
            PCWSTR(root_wide.as_ptr()),
            CF_SYNC_ROOT_INFO_STANDARD,
            buffer.as_mut_ptr().cast(),
            capacity as u32,
            Some(&mut returned),
        )
    };
    if let Err(error) = status {
        let code = error.code();
        if code == ERROR_CLOUD_FILE_NOT_UNDER_SYNC_ROOT.to_hresult()
            || code == ERROR_NOT_A_CLOUD_FILE.to_hresult()
            || code == STATUS_CLOUD_FILE_NOT_UNDER_SYNC_ROOT.to_hresult()
            || code == STATUS_NOT_A_CLOUD_FILE.to_hresult()
        {
            return Ok(RootProbe::Unregistered);
        }
        if code == ERROR_INSUFFICIENT_BUFFER.to_hresult()
            || code == ERROR_MORE_DATA.to_hresult()
            || code == STATUS_BUFFER_TOO_SMALL.to_hresult()
        {
            return Ok(RootProbe::Foreign);
        }
        return Err(CliError::Io(std::io::Error::other(format!(
            "CfGetSyncRootInfoByPath failed: {error}"
        ))));
    }
    let id_offset = offset_of!(CF_SYNC_ROOT_STANDARD_INFO, SyncRootIdentity);
    let returned = (returned as usize).min(capacity);
    if returned < id_offset {
        return Err(CliError::Io(std::io::Error::other(
            "CfGetSyncRootInfoByPath returned a truncated sync root header",
        )));
    }
    // SAFETY: `buffer` is 8-byte aligned, longer than the struct and zero where unwritten, and
    // every field of the struct accepts any bit pattern.
    let info = unsafe { &*(buffer.as_ptr().cast::<CF_SYNC_ROOT_STANDARD_INFO>()) };
    let id_len = info.SyncRootIdentityLength as usize;
    if id_offset.saturating_add(id_len) > returned {
        return Err(CliError::Io(std::io::Error::other(
            "CfGetSyncRootInfoByPath returned a truncated sync root identity",
        )));
    }
    // SAFETY: `id_offset + id_len` is within `returned`, which is clamped to the buffer size.
    let raw =
        unsafe { std::slice::from_raw_parts(buffer.as_ptr().cast::<u8>().add(id_offset), id_len) };
    if raw == expected {
        Ok(RootProbe::Owned)
    } else {
        Ok(RootProbe::Foreign)
    }
}

fn inspect_placeholder(path: &Path) -> Result<PlaceholderKind, std::io::Error> {
    inspect_placeholder_state(path).map(|(kind, _)| kind)
}

fn inspect_placeholder_state(path: &Path) -> Result<(PlaceholderKind, bool), std::io::Error> {
    let wide = encode_wide(path.as_os_str());
    // SAFETY: `wide` is a NUL-terminated path that outlives the call, and the result is checked.
    let handle = unsafe {
        CreateFileW(
            PCWSTR(wide.as_ptr()),
            GENERIC_READ.0,
            FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_SHARE_DELETE,
            None,
            OPEN_EXISTING,
            FILE_FLAG_BACKUP_SEMANTICS | FILE_FLAG_OPEN_REPARSE_POINT,
            None,
        )
    };
    let handle = match handle {
        Ok(handle) => handle,
        Err(error) => {
            let code = error.code();
            if code == ERROR_FILE_NOT_FOUND.to_hresult()
                || code == ERROR_PATH_NOT_FOUND.to_hresult()
            {
                return Ok((PlaceholderKind::Missing, false));
            }
            return Err(std::io::Error::other(error.to_string()));
        }
    };
    let _guard = HandleGuard(handle);
    probe_placeholder_handle(handle)
}

fn inspect_placeholder_handle(handle: HANDLE) -> Result<PlaceholderKind, std::io::Error> {
    probe_placeholder_handle(handle).map(|(kind, _)| kind)
}

fn probe_placeholder_handle(handle: HANDLE) -> Result<(PlaceholderKind, bool), std::io::Error> {
    let bytes = size_of::<CF_PLACEHOLDER_STANDARD_INFO>() + MAX_IDENTITY_BYTES;
    let words = bytes.div_ceil(size_of::<u64>());
    let mut buffer = vec![0u64; words];
    let capacity = buffer.len() * size_of::<u64>();
    let mut returned = 0u32;
    // SAFETY: the caller keeps `handle` open, and the pointer and capacity describe `buffer`.
    let status = unsafe {
        CfGetPlaceholderInfo(
            handle,
            CF_PLACEHOLDER_INFO_STANDARD,
            buffer.as_mut_ptr().cast(),
            capacity as u32,
            Some(&mut returned),
        )
    };
    if let Err(error) = status {
        let code = error.code();
        if code == ERROR_NOT_A_CLOUD_FILE.to_hresult()
            || code == ERROR_CLOUD_FILE_NOT_UNDER_SYNC_ROOT.to_hresult()
            || code == STATUS_NOT_A_CLOUD_FILE.to_hresult()
            || code == STATUS_CLOUD_FILE_NOT_UNDER_SYNC_ROOT.to_hresult()
        {
            return Ok((PlaceholderKind::Regular, false));
        }
        return Err(std::io::Error::other(error.to_string()));
    }
    let id_offset = offset_of!(CF_PLACEHOLDER_STANDARD_INFO, FileIdentity);
    let returned = (returned as usize).min(capacity);
    if written_span(returned, id_offset, 0).is_none() {
        return Err(std::io::Error::other(
            "CfGetPlaceholderInfo returned a truncated placeholder header",
        ));
    }
    // SAFETY: `buffer` is 8-byte aligned, longer than the struct and zero where unwritten, and
    // every field of the struct accepts any bit pattern.
    let info = unsafe { &*(buffer.as_ptr().cast::<CF_PLACEHOLDER_STANDARD_INFO>()) };
    let id_len = info.FileIdentityLength as usize;
    let Some(span) = written_span(returned, id_offset, id_len) else {
        return Err(std::io::Error::other(
            "CfGetPlaceholderInfo returned a truncated placeholder identity",
        ));
    };
    let identity = if span.is_empty() {
        None
    } else {
        // SAFETY: `span` lies within `returned`, which is clamped to the buffer size.
        let raw = unsafe {
            std::slice::from_raw_parts(buffer.as_ptr().cast::<u8>().add(span.start), span.len())
        };
        FileIdentity::decode(raw).ok()
    };
    // SAFETY: BY_HANDLE_FILE_INFORMATION holds only integers and FILETIMEs; zero is valid.
    let mut file_info: BY_HANDLE_FILE_INFORMATION = unsafe { zeroed() };
    // SAFETY: the caller keeps `handle` open and `file_info` is a live struct of this type.
    let attr_pinned = unsafe { GetFileInformationByHandle(handle, &mut file_info) }.is_ok()
        && (file_info.dwFileAttributes & FILE_ATTRIBUTE_PINNED.0) != 0;
    let pinned = info.PinState == CF_PIN_STATE_PINNED || attr_pinned;
    let kind = if info.InSyncState == CF_IN_SYNC_STATE_IN_SYNC {
        PlaceholderKind::InSync(identity)
    } else {
        PlaceholderKind::Dirty(identity)
    };
    Ok((kind, pinned))
}

fn is_cancelled(state: &ProviderState, transfer_key: i64) -> bool {
    state
        .cancelled
        .lock()
        .is_ok_and(|set| set.contains(&transfer_key))
}

fn clear_cancelled(state: &ProviderState, transfer_key: i64) {
    if let Ok(mut set) = state.cancelled.lock() {
        set.remove(&transfer_key);
    }
}

fn encode_wide(value: &std::ffi::OsStr) -> Vec<u16> {
    value.encode_wide().chain(std::iter::once(0)).collect()
}

fn strip_verbatim(path: PathBuf) -> PathBuf {
    match path.to_str() {
        Some(raw) if raw.starts_with(r"\\?\") => PathBuf::from(&raw[4..]),
        _ => path,
    }
}

fn relative_to_root(sync_root: &Path, full: &Path) -> Option<String> {
    relative_path(&sync_root.to_string_lossy(), &full.to_string_lossy())
}

fn provider_guid(remote_id: &str, sync_root: &Path) -> GUID {
    let mut hasher = blake3::Hasher::new();
    hasher.update(b"aruna-cloud-files-v2:");
    hasher.update(remote_id.as_bytes());
    hasher.update(&[0]);
    hasher.update(sync_root.to_string_lossy().to_lowercase().as_bytes());
    let digest = hasher.finalize();
    let mut bytes = [0u8; 16];
    bytes.copy_from_slice(&digest.as_bytes()[..16]);
    GUID::from_u128(u128::from_be_bytes(bytes))
}

fn set_readonly_wide(wide: &[u16], read_only: bool) {
    // SAFETY: every caller passes `wide` from `encode_wide`, so it is a NUL-terminated path.
    let current = unsafe { GetFileAttributesW(PCWSTR(wide.as_ptr())) };
    if current == INVALID_FILE_ATTRIBUTES || (current & FILE_ATTRIBUTE_DIRECTORY.0) != 0 {
        return;
    }
    let has_ro = (current & FILE_ATTRIBUTE_READONLY.0) != 0;
    if read_only == has_ro {
        return;
    }
    let next = if read_only {
        current | FILE_ATTRIBUTE_READONLY.0
    } else {
        current & !FILE_ATTRIBUTE_READONLY.0
    };
    // SAFETY: every caller passes `wide` from `encode_wide`, so it is a NUL-terminated path.
    let _ = unsafe { SetFileAttributesW(PCWSTR(wide.as_ptr()), FILE_FLAGS_AND_ATTRIBUTES(next)) };
}

fn reconcile_readonly(path: &Path, read_only: bool) {
    let wide = encode_wide(path.as_os_str());
    set_readonly_wide(&wide, read_only);
}

fn reconcile_readonly_tree(root: &Path, read_only: bool) {
    let mut dirs = vec![root.to_path_buf()];
    while let Some(dir) = dirs.pop() {
        let Ok(listing) = enumerate_on_disk(&dir) else {
            continue;
        };
        for child in listing.children {
            if child.is_dir {
                if child.populated_dir || child.is_regular_dir {
                    dirs.push(child.path);
                }
            } else {
                reconcile_readonly(&child.path, read_only);
            }
        }
    }
}

fn path_key(path: &Path) -> String {
    path.to_string_lossy().to_lowercase()
}

fn path_lock(state: &ProviderState, path: &Path) -> Arc<tokio::sync::Mutex<()>> {
    let key = path_key(path);
    let mut guard = state
        .path_locks
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    if let Some(existing) = guard.get(&key).and_then(Weak::upgrade) {
        return existing;
    }
    guard.retain(|_, weak| weak.strong_count() > 0);
    let lock = Arc::new(tokio::sync::Mutex::new(()));
    guard.insert(key, Arc::downgrade(&lock));
    lock
}

async fn lock_paths(
    state: &ProviderState,
    first: &Path,
    second: &Path,
) -> Vec<tokio::sync::OwnedMutexGuard<()>> {
    let first_key = path_key(first);
    let second_key = path_key(second);
    if first_key == second_key {
        return vec![path_lock(state, first).lock_owned().await];
    }
    let (first, second) = if first_key < second_key {
        (first, second)
    } else {
        (second, first)
    };
    let first_lock = path_lock(state, first).lock_owned().await;
    let second_lock = path_lock(state, second).lock_owned().await;
    vec![first_lock, second_lock]
}
