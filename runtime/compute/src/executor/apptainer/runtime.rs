//! Runs the supervisor and launcher processes that start, watch and stop a payload.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::fs::{File, OpenOptions};
use std::io::{Read, Write};
use std::os::fd::AsRawFd;
use std::os::unix::net::{UnixListener, UnixStream};
use std::path::{Path, PathBuf};
use std::process::{Command, ExitStatus, Stdio};
use std::time::{Duration, Instant};

use aruna_core::compute::{AttemptPhase, BackendError, OOM_KILLED};
use nix::unistd::{Pid as NixPid, setpgid, setsid};
use rustix::fs::{FallocateFlags, fallocate};
use rustix::io::{Errno, retry_on_intr};
use rustix::process::{Pid, PidfdFlags, Signal, pidfd_open, pidfd_send_signal};

use super::state::{
    ControlRecord, LaunchRecord, PayloadRecord, ProcessRecord, StatusRecord, read_json, write_json,
};
use aruna_clock::unix_timestamp_millis;

pub(super) const LOG_FILE_LIMIT: u64 = 64 * 1024 * 1024;
const LOG_PUNCH_STEP: u64 = 16 * 1024 * 1024;

pub fn supervisor(attempt_dir: &Path) -> Result<(), BackendError> {
    setsid().map_err(runtime_error)?;
    let lock = OpenOptions::new()
        .create(true)
        .truncate(false)
        .read(true)
        .write(true)
        .open(attempt_dir.join("exec.lock"))
        .map_err(io_error)?;
    lock.lock().map_err(io_error)?;
    let launch: LaunchRecord = read_json(&attempt_dir.join("launch.json"))?;
    configure_cgroup(&launch)?;
    let supervisor = process_record(std::process::id())?;
    write_json(&attempt_dir.join("supervisor.json"), &supervisor)?;

    let socket_path = attempt_dir.join("launcher.sock");
    remove_socket(&socket_path)?;
    let (_folder, short) = short_socket(&socket_path).map_err(io_error)?;
    let listener = UnixListener::bind(short).map_err(io_error)?;
    listener.set_nonblocking(true).map_err(io_error)?;
    let stdout = File::create(attempt_dir.join("logs/stdout")).map_err(io_error)?;
    let stderr = File::create(attempt_dir.join("logs/stderr")).map_err(io_error)?;
    let mut child = Command::new(std::env::current_exe().map_err(io_error)?)
        .arg("payload-launcher")
        .arg(attempt_dir)
        .stdin(Stdio::null())
        .stdout(Stdio::from(stdout))
        .stderr(Stdio::from(stderr))
        .spawn()
        .map_err(io_error)?;
    let process = process_record(child.id())?;
    let mut stream = accept_launcher(&listener, &mut child)?;
    let mut ready = [0u8; 1];
    stream.read_exact(&mut ready).map_err(io_error)?;
    if ready[0] != 1 {
        return Err(BackendError::Api(
            "invalid launcher readiness byte".to_string(),
        ));
    }
    // Recorded before the launcher is released so a poll can report the start
    // without waiting for the terminal status record.
    let started_at_ms = unix_timestamp_millis();
    write_json(
        &attempt_dir.join("payload.json"),
        &PayloadRecord {
            process,
            cgroup: launch.cgroup.clone(),
            started_at_ms: Some(started_at_ms),
        },
    )?;
    stream.write_all(&[1]).map_err(io_error)?;
    drop(stream);

    let started = Instant::now();
    let mut cancelled = false;
    let mut timed_out = false;
    let mut log_failure;
    let mut log_punched = [None; 2];
    let status = loop {
        let trimmed = trim_logs(
            attempt_dir,
            &mut log_punched,
            LOG_FILE_LIMIT,
            LOG_PUNCH_STEP,
        );
        log_failure = trim_failure(trimmed);
        if log_failure.is_some() {
            terminate(
                &launch.cgroup,
                Some(&read_json(&attempt_dir.join("payload.json"))?),
                Duration::from_millis(launch.stop_grace_ms),
            )?;
            break child.wait().map_err(io_error)?;
        }
        if let Some(status) = child.try_wait().map_err(io_error)? {
            break status;
        }
        let control: ControlRecord = read_json(&launch.control)?;
        if control.cancel {
            cancelled = true;
            terminate(
                &launch.cgroup,
                Some(&read_json(&attempt_dir.join("payload.json"))?),
                Duration::from_millis(launch.stop_grace_ms),
            )?;
            break child.wait().map_err(io_error)?;
        }
        if launch
            .walltime_ms
            .is_some_and(|limit| started.elapsed() >= Duration::from_millis(limit))
        {
            timed_out = true;
            terminate(
                &launch.cgroup,
                Some(&read_json(&attempt_dir.join("payload.json"))?),
                Duration::from_millis(launch.stop_grace_ms),
            )?;
            break child.wait().map_err(io_error)?;
        }
        std::thread::sleep(Duration::from_millis(100));
    };
    if !cgroup_empty(&launch.cgroup)? {
        kill_cgroup(&launch.cgroup)?;
        wait_empty(&launch.cgroup, Duration::from_secs(5))?;
    }
    let oom_killed = !cancelled && !timed_out && cgroup_oom(&launch.cgroup);
    let phase = log_failure.unwrap_or_else(|| {
        if oom_killed && matches!(status.code(), None | Some(0)) {
            AttemptPhase::Failed {
                reason: OOM_KILLED.to_string(),
            }
        } else {
            exit_phase(status, cancelled, timed_out)
        }
    });
    write_json(
        &attempt_dir.join("status.json"),
        &StatusRecord {
            phase,
            started_at_ms: Some(started_at_ms),
            finished_at_ms: unix_timestamp_millis(),
        },
    )?;
    remove_socket(&socket_path)
}

pub fn launcher(attempt_dir: &Path) -> Result<(), BackendError> {
    setpgid(NixPid::from_raw(0), NixPid::from_raw(0)).map_err(runtime_error)?;
    let launch: LaunchRecord = read_json(&attempt_dir.join("launch.json"))?;
    std::fs::write(
        launch.cgroup.join("cgroup.procs"),
        std::process::id().to_string(),
    )
    .map_err(io_error)?;
    let (folder, short) = short_socket(&attempt_dir.join("launcher.sock")).map_err(io_error)?;
    let mut stream = UnixStream::connect(short).map_err(io_error)?;
    drop(folder);
    stream.write_all(&[1]).map_err(io_error)?;
    let mut release = [0u8; 1];
    if stream.read_exact(&mut release).is_err() || release[0] != 1 {
        return Err(BackendError::Cancelled);
    }
    drop(stream);

    let mut command = Command::new("apptainer");
    command
        .arg("exec")
        .args(["--containall", "--cleanenv", "--no-home", "--userns"])
        .args(["--no-privs", "--no-eval"]);
    if launch.isolated_network {
        command.args(["--net", "--network", "none"]);
    }
    for bind in &launch.binds {
        let mode = if bind.writable { "rw" } else { "ro" };
        command.arg("--bind").arg(format!(
            "{}:{}:{mode}",
            bind.host.display(),
            bind.container.display()
        ));
    }
    if let Some(workdir) = &launch.workdir {
        command.arg("--pwd").arg(workdir);
    }
    command.arg(&launch.sif).args(&launch.argv);
    use std::os::unix::process::CommandExt;
    Err(io_error(command.exec()))
}

pub fn process_record(pid: u32) -> Result<ProcessRecord, BackendError> {
    let raw = Pid::from_raw(pid as i32)
        .ok_or_else(|| BackendError::Api(format!("invalid process id {pid}")))?;
    let _pidfd = pidfd_open(raw, PidfdFlags::empty()).map_err(pidfd_error)?;
    Ok(ProcessRecord {
        pid,
        start_ticks: read_start_ticks(pid)?,
    })
}

pub fn process_live(record: &ProcessRecord) -> Result<bool, BackendError> {
    let Some(pid) = Pid::from_raw(record.pid as i32) else {
        return Ok(false);
    };
    let _pidfd = match pidfd_open(pid, PidfdFlags::empty()) {
        Ok(pidfd) => pidfd,
        Err(rustix::io::Errno::SRCH) => return Ok(false),
        Err(error) => return Err(pidfd_error(error)),
    };
    match read_start_ticks(record.pid) {
        Ok(ticks) => Ok(ticks == record.start_ticks),
        Err(BackendError::NotFound(_)) => Ok(false),
        Err(error) => Err(error),
    }
}

pub fn terminate(
    cgroup: &Path,
    payload: Option<&PayloadRecord>,
    grace: Duration,
) -> Result<(), BackendError> {
    if let Some(payload) = payload {
        signal_process(&payload.process, Signal::TERM)?;
    }
    if wait_empty(cgroup, grace).is_ok() {
        return Ok(());
    }
    kill_cgroup(cgroup)?;
    wait_empty(cgroup, Duration::from_secs(5))
}

pub fn cgroup_empty(cgroup: &Path) -> Result<bool, BackendError> {
    match std::fs::read_to_string(cgroup.join("cgroup.procs")) {
        Ok(processes) => Ok(processes.trim().is_empty()),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(true),
        Err(error) => Err(io_error(error)),
    }
}

pub fn probe_cgroup(root: &Path) -> Result<(), BackendError> {
    std::fs::create_dir_all(root).map_err(io_error)?;
    let probe = root.join(format!(
        "aruna-health-{}-{}",
        std::process::id(),
        unix_timestamp_millis()
    ));
    std::fs::create_dir(&probe).map_err(io_error)?;
    let result = (|| {
        let kill = OpenOptions::new()
            .write(true)
            .open(probe.join("cgroup.kill"))
            .map_err(io_error)?;
        (&kill).write_all(b"1").map_err(io_error)
    })();
    let remove = std::fs::remove_dir(&probe).map_err(io_error);
    result.and(remove)
}

fn configure_cgroup(launch: &LaunchRecord) -> Result<(), BackendError> {
    std::fs::create_dir(&launch.cgroup)
        .or_else(|error| {
            if error.kind() == std::io::ErrorKind::AlreadyExists {
                Ok(())
            } else {
                Err(error)
            }
        })
        .map_err(io_error)?;
    std::fs::write(
        launch.cgroup.join("pids.max"),
        launch.pids_limit.to_string(),
    )
    .map_err(io_error)?;
    std::fs::write(
        launch.cgroup.join("memory.max"),
        launch.memory_bytes.to_string(),
    )
    .map_err(io_error)?;
    let quota = u64::from(launch.cpu_cores)
        .checked_mul(100_000)
        .ok_or_else(|| BackendError::InvalidSpec("CPU limit overflows".to_string()))?;
    std::fs::write(launch.cgroup.join("cpu.max"), format!("{quota} 100000")).map_err(io_error)?;
    Ok(())
}

fn signal_process(record: &ProcessRecord, signal: Signal) -> Result<(), BackendError> {
    let Some(pid) = Pid::from_raw(record.pid as i32) else {
        return Ok(());
    };
    let pidfd = match pidfd_open(pid, PidfdFlags::empty()) {
        Ok(pidfd) => pidfd,
        Err(rustix::io::Errno::SRCH) => return Ok(()),
        Err(error) => return Err(pidfd_error(error)),
    };
    match read_start_ticks(record.pid) {
        Ok(ticks) if ticks == record.start_ticks => {}
        Ok(_) | Err(BackendError::NotFound(_)) => return Ok(()),
        Err(error) => return Err(error),
    }
    pidfd_send_signal(pidfd, signal).map_err(pidfd_error)
}

fn read_start_ticks(pid: u32) -> Result<u64, BackendError> {
    let path = PathBuf::from(format!("/proc/{pid}/stat"));
    let stat = match std::fs::read_to_string(path) {
        Ok(stat) => stat,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            return Err(BackendError::NotFound(format!("process {pid}")));
        }
        Err(error) => return Err(io_error(error)),
    };
    parse_start_ticks(&stat)
}

fn parse_start_ticks(stat: &str) -> Result<u64, BackendError> {
    let end = stat
        .rfind(") ")
        .ok_or_else(|| BackendError::Api("invalid /proc stat command field".to_string()))?;
    stat[end + 2..]
        .split_whitespace()
        .nth(19)
        .ok_or_else(|| BackendError::Api("missing /proc start ticks".to_string()))?
        .parse()
        .map_err(|error| BackendError::Api(format!("invalid /proc start ticks: {error}")))
}

fn accept_launcher(
    listener: &UnixListener,
    child: &mut std::process::Child,
) -> Result<UnixStream, BackendError> {
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        match listener.accept() {
            Ok((stream, _)) => return Ok(stream),
            Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {}
            Err(error) => return Err(io_error(error)),
        }
        if let Some(status) = child.try_wait().map_err(io_error)? {
            return Err(BackendError::Api(format!(
                "payload launcher exited before readiness: {status}"
            )));
        }
        if Instant::now() >= deadline {
            return Err(BackendError::Timeout(
                "payload launcher readiness timed out".to_string(),
            ));
        }
        std::thread::sleep(Duration::from_millis(10));
    }
}

fn wait_empty(cgroup: &Path, timeout: Duration) -> Result<(), BackendError> {
    let deadline = Instant::now() + timeout;
    loop {
        if cgroup_empty(cgroup)? {
            return Ok(());
        }
        if Instant::now() >= deadline {
            return Err(BackendError::Timeout(
                "Apptainer cgroup did not become empty".to_string(),
            ));
        }
        std::thread::sleep(Duration::from_millis(50));
    }
}

fn kill_cgroup(cgroup: &Path) -> Result<(), BackendError> {
    match std::fs::write(cgroup.join("cgroup.kill"), b"1") {
        Ok(()) => Ok(()),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(io_error(error)),
    }
}

fn cgroup_oom(cgroup: &Path) -> bool {
    let Ok(events) = std::fs::read_to_string(cgroup.join("memory.events")) else {
        return false;
    };
    events.lines().any(|line| {
        line.strip_prefix("oom_kill ")
            .and_then(|count| count.trim().parse::<u64>().ok())
            .is_some_and(|count| count > 0)
    })
}

fn exit_phase(status: ExitStatus, cancelled: bool, timed_out: bool) -> AttemptPhase {
    if cancelled {
        AttemptPhase::Cancelled
    } else if timed_out {
        AttemptPhase::Failed {
            reason: "walltime exceeded".to_string(),
        }
    } else if let Some(code) = status.code() {
        AttemptPhase::Exited { code }
    } else {
        AttemptPhase::Failed {
            reason: "payload terminated by signal".to_string(),
        }
    }
}

/// How a job ends whose logs cannot be kept within their limit; `None` while they can.
pub(super) fn trim_failure(trimmed: Result<bool, BackendError>) -> Option<AttemptPhase> {
    match trimmed {
        Ok(false) => None,
        Ok(true) => Some(AttemptPhase::Failed {
            reason: "log limit exceeded".to_string(),
        }),
        Err(error) => Some(AttemptPhase::SystemError {
            reason: format!("the job logs could not be trimmed: {error}"),
        }),
    }
}

/// Punches holes in older bytes of `stdout` and `stderr` beyond `limit`.
/// Returns `true` only when the filesystem does not support hole punching.
fn trim_logs(
    attempt_dir: &Path,
    punched: &mut [Option<u64>; 2],
    limit: u64,
    step: u64,
) -> Result<bool, BackendError> {
    for (name, last_cut) in ["stdout", "stderr"].into_iter().zip(punched.iter_mut()) {
        if trim_log(&attempt_dir.join("logs").join(name), last_cut, limit, step)? {
            return Ok(true);
        }
    }
    Ok(false)
}

pub(super) fn trim_log(
    path: &Path,
    last_cut: &mut Option<u64>,
    limit: u64,
    step: u64,
) -> Result<bool, BackendError> {
    let len = path.metadata().map_err(io_error)?.len();
    if len <= limit {
        return Ok(false);
    }
    let cut = len - limit;
    if let Some(previous) = *last_cut
        && cut >= previous
        && cut - previous < step
    {
        return Ok(false);
    }
    let file = OpenOptions::new()
        .write(true)
        .open(path)
        .map_err(io_error)?;
    let flags = FallocateFlags::PUNCH_HOLE | FallocateFlags::KEEP_SIZE;
    let unsupported = punch_result(retry_on_intr(|| fallocate(&file, flags, 0, cut)))?;
    if !unsupported {
        *last_cut = Some(cut);
    }
    Ok(unsupported)
}

fn punch_result(result: rustix::io::Result<()>) -> Result<bool, BackendError> {
    match result {
        Ok(()) => Ok(false),
        Err(Errno::OPNOTSUPP | Errno::NOSYS) => Ok(true),
        Err(error) => Err(io_error(error.into())),
    }
}

/// A short name of a socket, valid while the returned folder is open. The address of a socket holds
/// 107 bytes at most, and the path of an attempt is soon longer.
pub(super) fn short_socket(socket: &Path) -> std::io::Result<(File, PathBuf)> {
    let (Some(folder), Some(name)) = (socket.parent(), socket.file_name()) else {
        return Err(std::io::ErrorKind::InvalidInput.into());
    };
    let folder = File::open(folder)?;
    let short = Path::new("/proc/self/fd").join(folder.as_raw_fd().to_string());
    Ok((folder, short.join(name)))
}

fn remove_socket(path: &Path) -> Result<(), BackendError> {
    match std::fs::remove_file(path) {
        Ok(()) => Ok(()),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(io_error(error)),
    }
}

fn runtime_error(error: nix::Error) -> BackendError {
    BackendError::Api(format!("Apptainer runtime: {error}"))
}

fn pidfd_error(error: rustix::io::Errno) -> BackendError {
    BackendError::Api(format!("Apptainer pidfd: {error}"))
}

fn io_error(error: std::io::Error) -> BackendError {
    BackendError::Api(format!("Apptainer runtime: {error}"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_start_ticks() {
        let mut fields = vec!["S".to_string()];
        fields.extend((4..=22).map(|field| field.to_string()));
        let stat = format!("123 (name with spaces) {}", fields.join(" "));
        assert_eq!(parse_start_ticks(&stat).unwrap(), 22);
    }

    #[test]
    fn punches_old_logs() {
        use std::os::unix::fs::MetadataExt;

        let root = tempfile::tempdir().unwrap();
        std::fs::create_dir(root.path().join("logs")).unwrap();
        let stdout_path = root.path().join("logs/stdout");
        File::create(root.path().join("logs/stderr")).unwrap();
        let limit = 64 * 1024u64;
        let step = 64 * 1024u64;

        let mut payload = vec![b'a'; 192 * 1024];
        let mut tail = vec![b'b'; 64 * 1024];
        tail[0] = b'S';
        *tail.last_mut().unwrap() = b'E';
        payload.extend_from_slice(&tail);
        let mut stdout = File::create(&stdout_path).unwrap();
        stdout.write_all(&payload).unwrap();
        stdout.sync_all().unwrap();
        let before_blocks = stdout_path.metadata().unwrap().blocks();

        let mut punched = [None; 2];
        assert!(!trim_logs(root.path(), &mut punched, limit, step).unwrap());
        assert_eq!(punched, [Some(192 * 1024), None]);

        let after_meta = stdout_path.metadata().unwrap();
        assert_eq!(after_meta.len(), 256 * 1024);
        assert!(after_meta.blocks() < before_blocks);
        let bytes = std::fs::read(&stdout_path).unwrap();
        assert!(bytes[..192 * 1024].iter().all(|&byte| byte == 0));
        assert_eq!(&bytes[192 * 1024..], tail.as_slice());

        // Less than `step` new bytes skips punching; reaching `step` punches to len - limit.
        let mut extra_one = vec![b'm'; 32 * 1024];
        extra_one[0] = b'M';
        stdout.write_all(&extra_one).unwrap();
        assert!(!trim_logs(root.path(), &mut punched, limit, step).unwrap());
        assert_eq!(punched[0], Some(192 * 1024));
        assert_eq!(std::fs::read(&stdout_path).unwrap()[192 * 1024], b'S');

        let mut extra_two = vec![b'n'; 32 * 1024];
        *extra_two.last_mut().unwrap() = b'N';
        stdout.write_all(&extra_two).unwrap();
        assert!(!trim_logs(root.path(), &mut punched, limit, step).unwrap());
        assert_eq!(punched[0], Some(256 * 1024));

        let updated = std::fs::read(&stdout_path).unwrap();
        assert_eq!(updated.len(), 320 * 1024);
        assert!(updated[..256 * 1024].iter().all(|&byte| byte == 0));
        let mut newest = extra_one;
        newest.extend_from_slice(&extra_two);
        assert_eq!(&updated[256 * 1024..], newest.as_slice());
    }

    #[test]
    fn maps_punch_errors() {
        assert!(!punch_result(Ok(())).unwrap());
        assert!(punch_result(Err(Errno::OPNOTSUPP)).unwrap());
        assert!(punch_result(Err(Errno::NOSYS)).unwrap());
        assert!(punch_result(Err(Errno::IO)).is_err());
    }

    #[test]
    fn reads_cgroup_oom() {
        let dir = tempfile::tempdir().unwrap();
        assert!(!cgroup_oom(dir.path()));
        std::fs::write(dir.path().join("memory.events"), "low 0\noom_kill 0\n").unwrap();
        assert!(!cgroup_oom(dir.path()));
        std::fs::write(dir.path().join("memory.events"), "oom 1\noom_kill 2\n").unwrap();
        assert!(cgroup_oom(dir.path()));
    }
}
