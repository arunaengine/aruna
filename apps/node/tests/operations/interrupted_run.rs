//! Tests interrupted workflow runs on a real node with a real coordinator and namespace jobs.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};
use std::{fs, sync::Arc};

use aruna_clock::{testing::poll_until, unix_timestamp_millis};
use aruna_compute::executor::ExecutorBackend;
use aruna_core::compute::{AttemptPhase as P, BackendError as E, offer::BackendCaps, *};
use bytes::Bytes;
use futures_util::StreamExt;
use serde_json::{Value, json};
use tokio_util::sync::CancellationToken as Cancel;

use crate::shared::{
    ChildNode, TestResult, child_coord_pids, create_group_http, read_s3_text, serve_child_node,
    wait_group_http, wait_until,
};

type Res<T> = Result<T, E>;
type StrMap = BTreeMap<String, String>;
type SpanMap = BTreeMap<String, (String, String)>;

const CHILD_TEST: &str = "compute_regime::interrupted_run::node_process";
const WAIT_LIMIT: Duration = Duration::from_secs(240);
const SAMPLES: [&str; 3] = ["a", "b", "c"];
const SNAKEFILE: &str = r#"workdir: workflow.basedir
S = ["a", "b", "c"]
rule all:
    input: "out/joined.txt", expand("out/first_{s}.txt", s=S), expand("out/follow_{s}.txt", s=S)
rule first:
    output: "out/first_{s}.txt"
    container: "docker://debian:stable-slim"
    shell: "TAG=first_{wildcards.s} id=$(cat /proc/sys/kernel/random/uuid); printf 'first:{wildcards.s}:%s\n' \"$id\" > {output}"
rule follow:
    input: "out/first_{s}.txt"
    output: "out/follow_{s}.txt"
    container: "docker://debian:stable-slim"
    shell: "TAG=follow_{wildcards.s} id=$(cat /proc/sys/kernel/random/uuid); touch /gate/ready_{wildcards.s}; while [ ! -f /gate/go_{wildcards.s} ]; do sleep 0.05; done; printf 'follow:{wildcards.s}:%s:%s\n' \"$id\" \"$(cat {input})\" > {output}"
rule join:
    input: expand("out/follow_{s}.txt", s=S)
    output: "out/joined.txt"
    container: "docker://debian:stable-slim"
    shell: "TAG=join id=$(cat /proc/sys/kernel/random/uuid); {{ printf 'join:%s\n' \"$id\"; cat {input}; }} > {output}"
"#;
const RUN_SH: &str = r#"d="$1"; g="$2"; w="$3"; shift 3; mkdir -p "$d/logs" "$d/mnt" "$d/root/uwe/work" "$d/root/uwe/control" "$d/root/uwe/home"
exec >"$d/logs/stdout" 2>"$d/logs/stderr"; find "$d/root" -name '*.sh' -exec chmod +x {} +
lbl=$(grep -rho 'TAG=[a-z_]*' "$d/root" 2>/dev/null | head -n1 | cut -d= -f2); lbl="${lbl:-other}"
printf '%s' "$lbl" > "$d/label"; printf '%s\t%s\n' "$(basename "$d")" "$lbl" >> "$d/../../starts.log"
t=$(awk -F')' '{split($2,a," "); print a[20]}' /proc/$$/stat); printf '%s %s %s\n' "$$" "$t" "$(date +%s%3N)" > "$d/pid.t" && mv "$d/pid.t" "$d/pid"
set +e; unshare --user --map-root-user --mount bash -c 'set -e; m="$1"; r="$2"; g="$3"; w="$4"; shift 4; mount -t tmpfs tmpfs "$m"; mkdir -p "$m/gate" "$m/old"
for x in usr etc dev proc tmp var; do [ -d "/$x" ] && [ ! -L "/$x" ] && mkdir -p "$m/$x" && mount --rbind "/$x" "$m/$x"; done
for l in bin lib lib64 sbin; do [ -L "/$l" ] && ln -s "$(readlink "/$l")" "$m/$l" || { [ -d "/$l" ] && mkdir -p "$m/$l" && mount --rbind "/$l" "$m/$l"; }; done
for x in "$r"/*; do [ -e "$x" ] && n=$(basename "$x") && mkdir -p "$m/$n" && mount --bind "$x" "$m/$n"; done
mount --bind "$g" "$m/gate"; cd "$m"; pivot_root . old; umount -l /old; export HOME=/uwe/home PATH=/usr/bin:/bin; cd "$w"; exec "$@"' _ "$d/mnt" "$d/root" "$g" "$w" "$@"
rc=$?; printf '%s %s\n' "$rc" "$(date +%s%3N)" > "$d/exit.t" && mv "$d/exit.t" "$d/exit"; exit "$rc""#;

struct NamespaceBackend {
    root: PathBuf,
    gate: PathBuf,
}

impl NamespaceBackend {
    fn dir(&self, c: &FenceContext) -> PathBuf {
        self.root.join("attempts").join(c.attempt.external_name())
    }

    fn read_status(&self, c: &FenceContext) -> Res<AttemptStatus> {
        let (d, name) = (self.dir(c), c.attempt.external_name());
        let p = nums(&d.join("pid")).ok_or_else(|| E::NotFound(name.clone()))?;
        let lbl = fs::read_to_string(d.join("label")).unwrap_or_default();
        let held = !lbl.is_empty() && self.gate.join(format!("hold_{lbl}")).exists();
        let gone = d.join("cancelled").exists();
        let live = !held && !gone && !d.join("exit").exists() && pid_live(p[0] as u32, p[1] as u64);
        let now = unix_timestamp_millis();
        let (phase, end) = match (held || live, nums(&d.join("exit")), gone) {
            (true, _, _) => (P::Running, None),
            (_, Some(e), false) => (P::Exited { code: e[0] as i32 }, Some(e[1] as u64)),
            (_, e, true) => (P::Cancelled, Some(e.map_or(now, |v| v[1] as u64))),
            (_, None, false) => (
                P::SystemError {
                    reason: "exited".into(),
                },
                Some(now),
            ),
        };
        Ok(AttemptStatus {
            phase,
            backend_ref: name,
            started_at_ms: Some(p[2] as u64),
            finished_at_ms: end,
            detail: None,
        })
    }
}

#[async_trait::async_trait]
impl ExecutorBackend for NamespaceBackend {
    fn kind(&self) -> ExecutorKind {
        ExecutorKind::Apptainer
    }
    fn run_identity(&self) -> UserSpec {
        UserSpec {
            uid: 1000,
            gid: 1000,
        }
    }
    async fn health(&self) -> Res<()> {
        Ok(())
    }
    async fn fence(&self, _: &FenceContext) -> Res<()> {
        Ok(())
    }
    async fn status(&self, c: &FenceContext) -> Res<AttemptStatus> {
        self.read_status(c)
    }
    async fn cleanup(&self, c: &FenceContext) -> Res<()> {
        let _ = fs::remove_dir_all(self.dir(c).join("root"));
        Ok(())
    }
    fn capabilities(&self) -> BackendCaps {
        let mut limits = ResourceEnvelope::default();
        (
            limits.max_cpu_cores,
            limits.max_ram_bytes,
            limits.max_concurrent,
        ) = (Some(8), Some(8 << 30), Some(8));
        BackendCaps {
            file_staging: true,
            local_site: true,
            limits,
            ..Default::default()
        }
    }
    async fn resolve_image(&self, img: &str, _: &Cancel) -> Res<String> {
        let r = img.split_once(':').map_or(img, |(n, _)| n);
        let d = blake3::hash(img.as_bytes()).to_hex();
        Ok(if img.contains("@sha256:") {
            img.into()
        } else {
            format!("{r}@sha256:{d}")
        })
    }
    async fn submit(&self, c: &FenceContext, s: &TaskSpec, tok: &Cancel) -> Res<AttemptStatus> {
        if let Ok(st) = self.read_status(c) {
            return Ok(st);
        }
        if tok.is_cancelled() {
            return Err(E::Cancelled);
        }
        let (d, root) = (self.dir(c), self.dir(c).join("root"));
        fs::create_dir_all(&root).map_err(err)?;
        for inp in &s.inputs {
            let rel = normalize_container_path(&inp.path).map_err(E::InvalidSpec)?;
            let host = root.join(rel.strip_prefix("/").unwrap_or(&rel));
            if let Some(p) = host.parent() {
                fs::create_dir_all(p).map_err(err)?;
            }
            let Some(mut st) = inp.take_stream() else {
                return Err(E::Unavailable("used".into()));
            };
            let mut buf = Vec::new();
            while let Some(ch) = st.next().await {
                buf.extend_from_slice(&ch.map_err(err)?);
            }
            fs::write(&host, &buf).map_err(err)?;
        }
        let wd = s.workdir.as_deref().unwrap_or("/uwe/work");
        let mut cmd = Command::new("setsid");
        cmd.args(["-f", "bash", "-c", RUN_SH, "_"])
            .arg(&d)
            .arg(&self.gate)
            .arg(wd);
        cmd.args(s.entrypoint.iter().flatten()).args(&s.command);
        cmd.stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null());
        let _ = cmd.envs(s.effective_env()).spawn().map_err(err)?;
        poll_until(Duration::from_secs(5), || async {
            self.read_status(c).ok()
        })
        .await
        .ok_or_else(|| E::Timeout("no pid".into()))
    }
    async fn cancel(&self, c: &FenceContext) -> Res<CancelEvidence> {
        let d = self.dir(c);
        let Ok(st) = self.read_status(c) else {
            return Ok(CancelEvidence::AlreadyGone);
        };
        if st.is_terminal() {
            return Ok(CancelEvidence::Stopped(st));
        }
        fs::write(d.join("cancelled"), b"1").map_err(err)?;
        if let Some(v) = nums(&d.join("pid")) {
            signal(&format!("-{}", v[0]), "KILL");
        }
        Ok(CancelEvidence::Stopped(self.read_status(c)?))
    }
    async fn fetch_logs(&self, c: &FenceContext, _: &LogLimits) -> Res<LogTails> {
        let stdout = fs::read(self.dir(c).join("logs/stdout")).unwrap_or_default();
        let stderr = fs::read(self.dir(c).join("logs/stderr")).unwrap_or_default();
        let (stdout_total, stderr_total) = (stdout.len() as u64, stderr.len() as u64);
        Ok(LogTails {
            stdout,
            stderr,
            stdout_total,
            stderr_total,
            stdout_truncated: false,
            stderr_truncated: false,
        })
    }
    async fn fetch_output(&self, c: &FenceContext, path: &str) -> Res<TaskOutput> {
        if !self.read_status(c)?.is_terminal() {
            return Err(E::InvalidSpec("live".into()));
        }
        let norm = normalize_container_path(path).map_err(E::InvalidSpec)?;
        let p = self
            .dir(c)
            .join("root")
            .join(norm.strip_prefix("/").unwrap_or(&norm));
        let b = fs::read(p).map_err(err)?;
        let chunks = Box::pin(futures_util::stream::iter(vec![Ok(Bytes::from(b.clone()))]));
        Ok(TaskOutput {
            size: b.len() as u64,
            chunks,
        })
    }
    async fn list_outputs(&self, c: &FenceContext, pat: &str) -> Res<Vec<String>> {
        if !self.read_status(c)?.is_terminal() {
            return Err(E::InvalidSpec("live".into()));
        }
        let g = OutputMatcher::new([pat]).map_err(E::InvalidSpec)?;
        let r = self.dir(c).join("root");
        let pref = literal_prefix(pat).map_err(E::InvalidSpec)?;
        let b = r.join(pref.strip_prefix("/").unwrap_or(&pref));
        let raw = Command::new("find")
            .arg(b)
            .args(["-type", "f"])
            .output()
            .map_err(err)?;
        let mut out = Vec::new();
        for l in String::from_utf8_lossy(&raw.stdout).lines() {
            if let Ok(rel) = Path::new(l).strip_prefix(&r)
                && out.len() < MAX_OUTPUT_MATCHES
            {
                let abs = format!("/{}", rel.display());
                if g.is_match(&abs) {
                    out.push(abs);
                }
            }
        }
        out.sort();
        Ok(out)
    }
    async fn reconcile(&self, c: &FenceContext) -> ReconcileEvidence {
        match self.read_status(c) {
            Ok(status) => ReconcileEvidence::Adoptable(AdoptableEvidence {
                status,
                resume: ResumePoint::Observe,
            }),
            Err(E::NotFound(_)) => ReconcileEvidence::Absent,
            Err(e) => ReconcileEvidence::Unavailable(e),
        }
    }
}
