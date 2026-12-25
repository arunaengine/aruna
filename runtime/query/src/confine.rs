//! Holds a worker inside an operating system memory limit before it is sent its request: a cgroup
//! v2 child where this process's cgroup is delegated on Linux, a Job Object on Windows.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::process::Child;

/// What keeps one worker inside its limit for as long as it runs.
pub(crate) enum Confinement {
    /// Its own cgroup below a delegated parent, removed once the worker has exited.
    #[cfg(target_os = "linux")]
    Cgroup(std::path::PathBuf),
    /// A Job Object that kills the worker when the handle closes.
    #[cfg(windows)]
    Job(windows::Job),
    /// No operating system limit: the memory pool, the resident watchdog and the deadline remain.
    #[cfg_attr(windows, allow(dead_code))]
    Pool,
}

impl Confinement {
    /// Whether the worker ran into the limit of its own cgroup. A kill from outside or for a
    /// shortage of the whole host leaves no such event.
    pub(crate) fn limit_reached(&self) -> bool {
        #[cfg(target_os = "linux")]
        if let Confinement::Cgroup(path) = self {
            let events = std::fs::read_to_string(path.join("memory.events")).unwrap_or_default();
            let mut counts = events.lines().filter_map(|line| line.strip_prefix("oom "));
            return counts.any(|count| count != "0");
        }
        false
    }
}

impl Drop for Confinement {
    fn drop(&mut self) {
        #[cfg(target_os = "linux")]
        if let Confinement::Cgroup(path) = self {
            let _ = std::fs::remove_dir(path);
        }
    }
}

/// Confines `child` to `limit` bytes. On Windows a failed assignment is an error, so no worker
/// runs unconfined; on Linux an undelegated cgroup falls back to the pool.
pub(crate) fn confine(child: &Child, limit: u64) -> std::io::Result<Confinement> {
    #[cfg(target_os = "linux")]
    {
        match cgroup::delegated_parent() {
            Some(parent) => cgroup::place(&parent, child.id(), limit),
            None => Ok(Confinement::Pool),
        }
    }
    #[cfg(windows)]
    {
        windows::Job::confine(child, limit).map(Confinement::Job)
    }
    #[cfg(not(any(target_os = "linux", windows)))]
    {
        let _ = (child, limit);
        Ok(Confinement::Pool)
    }
}

/// Whether workers get an operating system memory limit on this host.
pub(crate) fn enforced() -> bool {
    #[cfg(target_os = "linux")]
    {
        cgroup::delegated_parent().is_some()
    }
    #[cfg(not(target_os = "linux"))]
    {
        cfg!(windows)
    }
}

#[cfg(target_os = "linux")]
mod cgroup {
    use std::path::{Path, PathBuf};

    use super::Confinement;

    const ROOT: &str = "/sys/fs/cgroup";

    /// The parent of this process's cgroup v2 when it hands the memory controller to its children
    /// and lets this process create them, as a delegated systemd unit or container does.
    pub(super) fn delegated_parent() -> Option<PathBuf> {
        let own = std::fs::read_to_string("/proc/self/cgroup").ok()?;
        let own = own.lines().find_map(|line| line.strip_prefix("0::"))?;
        let own = Path::new(ROOT).join(own.trim_start_matches('/'));
        let parent = own.parent()?.to_path_buf();
        let controls = std::fs::read_to_string(parent.join("cgroup.subtree_control")).ok()?;
        let delegated = controls
            .split_whitespace()
            .any(|control| control == "memory");
        let writable = rustix::fs::access(&parent, rustix::fs::Access::WRITE_OK).is_ok();
        (delegated && writable && parent.starts_with(ROOT)).then_some(parent)
    }

    /// Creates the worker's own cgroup with `memory.max` and moves `pid` into it.
    pub(super) fn place(parent: &Path, pid: u32, limit: u64) -> std::io::Result<Confinement> {
        let path = parent.join(format!("aruna-query-{pid}"));
        std::fs::create_dir(&path)?;
        let confinement = Confinement::Cgroup(path.clone());
        std::fs::write(path.join("memory.max"), limit.to_string())?;
        // Swap would let the worker outgrow its limit without the kernel ending it. A kernel
        // without swap accounting has no such file, and then no swap to give the worker either.
        match std::fs::write(path.join("memory.swap.max"), "0") {
            Ok(()) => {}
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => tracing::warn!(%error, "A query worker's swap is not limited"),
        }
        std::fs::write(path.join("cgroup.procs"), pid.to_string())?;
        Ok(confinement)
    }
}

#[cfg(windows)]
pub(crate) mod windows {
    // Job Objects are reachable only through raw Win32 calls.
    #![allow(unsafe_code)]

    use std::os::windows::io::AsRawHandle;
    use std::process::Child;

    use windows_sys::Win32::Foundation::{CloseHandle, HANDLE};
    use windows_sys::Win32::System::JobObjects::{
        AssignProcessToJobObject, CreateJobObjectW, IsProcessInJob, JOB_OBJECT_LIMIT_JOB_MEMORY,
        JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE, JOBOBJECT_EXTENDED_LIMIT_INFORMATION,
        JobObjectExtendedLimitInformation, SetInformationJobObject,
    };

    /// A Job Object holding one worker; closing it kills the worker.
    pub(crate) struct Job(HANDLE);

    // SAFETY: the handle is owned by this value alone and Windows handles are process-wide.
    unsafe impl Send for Job {}

    impl Job {
        pub(crate) fn confine(child: &Child, limit: u64) -> std::io::Result<Self> {
            // SAFETY: plain Win32 calls on a fresh job handle and the child's live process handle.
            unsafe {
                let job = Job(CreateJobObjectW(std::ptr::null(), std::ptr::null()));
                if job.0.is_null() {
                    return Err(std::io::Error::last_os_error());
                }
                let mut limits = JOBOBJECT_EXTENDED_LIMIT_INFORMATION::default();
                limits.BasicLimitInformation.LimitFlags =
                    JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE | JOB_OBJECT_LIMIT_JOB_MEMORY;
                limits.JobMemoryLimit = usize::try_from(limit).unwrap_or(usize::MAX);
                let size = std::mem::size_of::<JOBOBJECT_EXTENDED_LIMIT_INFORMATION>() as u32;
                let info = std::ptr::from_ref(&limits).cast();
                let set =
                    SetInformationJobObject(job.0, JobObjectExtendedLimitInformation, info, size);
                if set == 0 {
                    return Err(std::io::Error::last_os_error());
                }
                let process = child.as_raw_handle() as HANDLE;
                if AssignProcessToJobObject(job.0, process) == 0 {
                    return Err(std::io::Error::last_os_error());
                }
                let mut inside = 0;
                if IsProcessInJob(process, job.0, &mut inside) == 0 || inside == 0 {
                    return Err(std::io::Error::other("the worker is not in its job"));
                }
                Ok(job)
            }
        }
    }

    impl Drop for Job {
        fn drop(&mut self) {
            // SAFETY: the handle was returned by CreateJobObjectW and is closed once.
            unsafe { CloseHandle(self.0) };
        }
    }
}

#[cfg(all(test, target_os = "linux"))]
mod tests {
    use super::*;

    #[test]
    fn reads_limit_events() {
        // The kernel counts a kill for a shortage of the host as `oom_kill` alone.
        for (events, reached) in [
            ("max 9\noom 1\noom_kill 1\n", true),
            ("max 0\noom 0\noom_kill 1\n", false),
        ] {
            let cgroup = tempfile::tempdir().unwrap();
            std::fs::write(cgroup.path().join("memory.events"), events).unwrap();
            let confinement = Confinement::Cgroup(cgroup.path().to_path_buf());
            assert_eq!(confinement.limit_reached(), reached, "{events}");
        }
    }

    #[test]
    fn pool_without_delegation() {
        // On a host whose cgroup is not delegated, a worker runs under the pool and watchdog only.
        let mut child = std::process::Command::new("/bin/sleep")
            .arg("30")
            .spawn()
            .unwrap();
        let confinement = confine(&child, 64 << 20);
        let _ = child.kill();
        let _ = child.wait();
        let expected = cgroup::delegated_parent().is_some();
        assert_eq!(matches!(confinement, Ok(Confinement::Cgroup(_))), expected);
        assert_eq!(enforced(), expected);
    }
}
