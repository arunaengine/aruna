//! Native Windows Cloud Files API (`cldapi.dll`) sync root bridge for Windows 10 and Windows 11.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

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
    FILE_NOTIFY_CHANGE_LAST_WRITE, FILE_NOTIFY_CHANGE_SIZE, FILE_NOTIFY_INFORMATION,
    FILE_READ_ATTRIBUTES, FILE_SHARE_DELETE, FILE_SHARE_NONE, FILE_SHARE_READ, FILE_SHARE_WRITE,
    FILE_WRITE_ATTRIBUTES, FIND_FIRST_EX_ON_DISK_ENTRIES_ONLY, FileDispositionInfo, FindClose,
    FindExInfoBasic, FindExSearchNameMatch, FindFirstFileExW, FindNextFileW, GetFileAttributesW,
    GetFileInformationByHandle, INVALID_FILE_ATTRIBUTES, OPEN_EXISTING, ReadDirectoryChangesW,
    SetFileAttributesW, SetFileInformationByHandle, WIN32_FIND_DATAW,
};
use windows::Win32::System::IO::{CancelIoEx, DeviceIoControl, GetOverlappedResult, OVERLAPPED};
use windows::Win32::System::Ioctl::{FSCTL_READ_FILE_USN_DATA, USN_RECORD_V2};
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
    object_key, plan_chunks, prepare_placeholders, rebind_store_path, refresh_stage_path,
    refresh_store_path, relative_to_root as relative_path, save_deletes, save_rebinds,
    save_refreshes, save_uploads, unix_to_filetime, upload_store_path,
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

#[link(name = "ntdll")]
unsafe extern "system" {
    fn RtlGetVersion(version: *mut OSVERSIONINFOW) -> NTSTATUS;
}

/// Queries the real Windows build number via `RtlGetVersion`, unaffected by app manifests.
pub fn windows_build() -> u32 {
    let mut info: OSVERSIONINFOW = unsafe { zeroed() };
    info.dwOSVersionInfoSize = size_of::<OSVERSIONINFOW>() as u32;
    let status = unsafe { RtlGetVersion(&mut info) };
    if status == STATUS_SUCCESS {
        info.dwBuildNumber
    } else {
        0
    }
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
        let attrs = unsafe { GetFileAttributesW(PCWSTR(wide.as_ptr())) };
        let had_readonly =
            attrs != INVALID_FILE_ATTRIBUTES && (attrs & FILE_ATTRIBUTE_READONLY.0) != 0;
        if had_readonly {
            let cleared = attrs & !FILE_ATTRIBUTE_READONLY.0;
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

fn set_readonly_wide(wide: &[u16], read_only: bool) {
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
    let _ = unsafe { SetFileAttributesW(PCWSTR(wide.as_ptr()), FILE_FLAGS_AND_ATTRIBUTES(next)) };
}

fn reconcile_readonly(path: &Path, read_only: bool) {
    let wide = encode_wide(path.as_os_str());
    set_readonly_wide(&wide, read_only);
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

struct SyncRootGuard {
    connection: Option<CF_CONNECTION_KEY>,
    context: Option<*const ProviderState>,
}

impl SyncRootGuard {
    /// Disconnects callbacks explicitly and reclaims `ProviderState` only if disconnect succeeds.
    fn disconnect(mut self) -> Result<(), CliError> {
        let Some(connection) = self.connection.take() else {
            return Ok(());
        };
        let result = unsafe { CfDisconnectSyncRoot(connection) };
        match result {
            Ok(()) => {
                if let Some(raw) = self.context.take() {
                    unsafe {
                        drop(Arc::from_raw(raw));
                    }
                }
                Ok(())
            }
            Err(error) => {
                // Keep the callback context Arc alive until process exit if disconnect fails.
                self.context.take();
                Err(CliError::Io(std::io::Error::other(format!(
                    "CfDisconnectSyncRoot failed: {error}"
                ))))
            }
        }
    }
}

impl Drop for SyncRootGuard {
    fn drop(&mut self) {
        if let Some(connection) = self.connection.take() {
            let disconnected = unsafe { CfDisconnectSyncRoot(connection) }.is_ok();
            if let Some(raw) = self.context.take()
                && disconnected
            {
                unsafe {
                    drop(Arc::from_raw(raw));
                }
            }
        }
    }
}

struct HandleGuard(HANDLE);

impl Drop for HandleGuard {
    fn drop(&mut self) {
        unsafe {
            let _ = CloseHandle(self.0);
        }
    }
}

struct LocalSnapshot {
    file: NamedTempFile,
    file_id: i64,
    usn: i64,
    size: u64,
    modified: Option<SystemTime>,
    md5_etag: String,
}

/// Registers or reconnects a Windows Cloud Files sync root and serves callbacks until `shutdown`.
pub async fn run_sync_root(
    _config: CloudMountConfig,
    _shutdown: CancellationToken,
) -> Result<(), CliError> {
    Err(CliError::usage("sync root setup pending"))
}
fn read_file_id(handle: HANDLE) -> Option<i64> {
    let mut info: BY_HANDLE_FILE_INFORMATION = unsafe { zeroed() };
    let ok = unsafe { GetFileInformationByHandle(handle, &mut info) };
    ok.ok()
        .map(|()| ((u64::from(info.nFileIndexHigh) << 32) | u64::from(info.nFileIndexLow)) as i64)
}

fn read_file_usn(handle: HANDLE) -> i64 {
    let mut buffer = [0u64; 128];
    let mut returned = 0u32;
    let ok = unsafe {
        DeviceIoControl(
            handle,
            FSCTL_READ_FILE_USN_DATA,
            None,
            0,
            Some(buffer.as_mut_ptr().cast()),
            (buffer.len() * size_of::<u64>()) as u32,
            Some(&mut returned),
            None,
        )
    };
    if ok.is_err() || (returned as usize) < size_of::<USN_RECORD_V2>() {
        return 0;
    }
    let record = unsafe { &*(buffer.as_ptr().cast::<USN_RECORD_V2>()) };
    record.Usn
}

unsafe fn callback_state<'a>(info: *const CF_CALLBACK_INFO) -> Option<&'a ProviderState> {
    if info.is_null() {
        return None;
    }
    let ptr = unsafe { (*info).CallbackContext } as *const ProviderState;
    if ptr.is_null() {
        None
    } else {
        Some(unsafe { &*ptr })
    }
}

unsafe fn decode_identity(info: &CF_CALLBACK_INFO) -> Result<FileIdentity, CliError> {
    if info.FileIdentity.is_null() || info.FileIdentityLength == 0 {
        return Err(CliError::usage("empty Cloud Files identity"));
    }
    let slice = unsafe {
        std::slice::from_raw_parts(
            info.FileIdentity.cast::<u8>(),
            info.FileIdentityLength as usize,
        )
    };
    FileIdentity::decode(slice)
}

unsafe fn relative_dir(state: &ProviderState, info: &CF_CALLBACK_INFO) -> String {
    if let Ok(id) = unsafe { decode_identity(info) } {
        let base = state.backend.prefix();
        if let Some(rest) = id.key.strip_prefix(base) {
            return rest.trim_matches('/').to_string();
        }
    }
    let path = unsafe { full_path(info) };
    relative_to_root(&state.sync_root, &path).unwrap_or_default()
}

unsafe fn full_path(info: &CF_CALLBACK_INFO) -> PathBuf {
    let volume = unsafe { read_pcwstr(info.VolumeDosName) };
    let normalized = unsafe { read_pcwstr(info.NormalizedPath) };
    PathBuf::from(format!("{volume}{normalized}"))
}

unsafe fn read_pcwstr(ptr: PCWSTR) -> String {
    if ptr.0.is_null() {
        return String::new();
    }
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
    if let Err(error) = unsafe { CfExecute(&header, &mut parameters) } {
        eprintln!("warning: CfExecute(TRANSFER_PLACEHOLDERS) failed: {error}");
        return false;
    }
    status == STATUS_SUCCESS
}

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
    if let Err(error) = unsafe { CfExecute(&header, &mut parameters) } {
        eprintln!("warning: CfExecute(TRANSFER_DATA) failed: {error}");
        return false;
    }
    true
}

enum AckKind {
    Delete,
    Rename,
}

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
    if let Err(error) = unsafe { CfExecute(&header, &mut parameters) } {
        eprintln!("warning: CfExecute({label}) failed: {error}");
        return false;
    }
    true
}

unsafe fn ack_delete(info: &CF_CALLBACK_INFO, status: NTSTATUS) -> bool {
    unsafe { ack_operation(info, AckKind::Delete, status) }
}

unsafe fn ack_rename(info: &CF_CALLBACK_INFO, status: NTSTATUS) -> bool {
    unsafe { ack_operation(info, AckKind::Rename, status) }
}

fn probe_sync_root(root_wide: &[u16], expected: &[u8]) -> Result<RootProbe, CliError> {
    let bytes = size_of::<CF_SYNC_ROOT_STANDARD_INFO>() + MAX_ROOT_IDENTITY;
    let words = bytes.div_ceil(size_of::<u64>());
    let mut buffer = vec![0u64; words];
    let capacity = buffer.len() * size_of::<u64>();
    let mut returned = 0u32;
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
        if code == HRESULT::from_win32(ERROR_CLOUD_FILE_NOT_UNDER_SYNC_ROOT.0)
            || code == HRESULT::from_win32(ERROR_NOT_A_CLOUD_FILE.0)
            || code == HRESULT::from_nt(STATUS_CLOUD_FILE_NOT_UNDER_SYNC_ROOT.0)
            || code == HRESULT::from_nt(STATUS_NOT_A_CLOUD_FILE.0)
        {
            return Ok(RootProbe::Unregistered);
        }
        if code == HRESULT::from_win32(ERROR_INSUFFICIENT_BUFFER.0)
            || code == HRESULT::from_win32(ERROR_MORE_DATA.0)
            || code == HRESULT::from_nt(STATUS_BUFFER_TOO_SMALL.0)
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
    let info = unsafe { &*(buffer.as_ptr().cast::<CF_SYNC_ROOT_STANDARD_INFO>()) };
    let id_len = info.SyncRootIdentityLength as usize;
    if id_offset.saturating_add(id_len) > returned {
        return Err(CliError::Io(std::io::Error::other(
            "CfGetSyncRootInfoByPath returned a truncated sync root identity",
        )));
    }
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
            if code == HRESULT::from_win32(ERROR_FILE_NOT_FOUND.0)
                || code == HRESULT::from_win32(ERROR_PATH_NOT_FOUND.0)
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
        if code == HRESULT::from_win32(ERROR_NOT_A_CLOUD_FILE.0)
            || code == HRESULT::from_win32(ERROR_CLOUD_FILE_NOT_UNDER_SYNC_ROOT.0)
            || code == HRESULT::from_nt(STATUS_NOT_A_CLOUD_FILE.0)
            || code == HRESULT::from_nt(STATUS_CLOUD_FILE_NOT_UNDER_SYNC_ROOT.0)
        {
            return Ok((PlaceholderKind::Regular, false));
        }
        return Err(std::io::Error::other(error.to_string()));
    }
    let id_offset = offset_of!(CF_PLACEHOLDER_STANDARD_INFO, FileIdentity);
    let returned = (returned as usize).min(capacity);
    let info = unsafe { &*(buffer.as_ptr().cast::<CF_PLACEHOLDER_STANDARD_INFO>()) };
    let id_len = info.FileIdentityLength as usize;
    let identity = if returned >= id_offset.saturating_add(id_len) && id_len > 0 {
        let raw = unsafe {
            std::slice::from_raw_parts(buffer.as_ptr().cast::<u8>().add(id_offset), id_len)
        };
        FileIdentity::decode(raw).ok()
    } else {
        None
    };
    let mut file_info: BY_HANDLE_FILE_INFORMATION = unsafe { zeroed() };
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
