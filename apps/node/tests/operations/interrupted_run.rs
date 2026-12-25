//! Tests interrupted workflow runs on a real node with a real coordinator and namespace jobs.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};
use std::{
    fs,
    sync::{Arc, Mutex},
};

use aruna_clock::{testing::poll_until, unix_timestamp_millis};
use aruna_compute::executor::ExecutorBackend;
use aruna_core::compute::{AttemptPhase as P, BackendError as E, offer::BackendCaps, *};
use bytes::Bytes;
use futures_util::StreamExt;
use reqwest::Method;
use serde_json::{Value, json};
use tokio::runtime::Handle;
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
    retries: 1
    container: "docker://debian:stable-slim"
    shell: "TAG=follow_{wildcards.s} id=$(cat /proc/sys/kernel/random/uuid); if rm /gate/fail_{wildcards.s} 2> /dev/null; then exit 3; fi; touch /gate/ready_{wildcards.s}; while [ ! -f /gate/go_{wildcards.s} ]; do sleep 0.05; done; printf 'follow:{wildcards.s}:%s:%s\n' \"$id\" \"$(cat {input})\" > {output}"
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

#[derive(Clone)]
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
        let (probe, c, runtime) = (self.clone(), c.clone(), Handle::current());
        let wait = move || {
            let started = || std::future::ready(probe.read_status(&c).ok());
            runtime.block_on(poll_until(WAIT_LIMIT, started))
        };
        let started = tokio::task::spawn_blocking(wait).await.map_err(err)?;
        started.ok_or_else(|| E::Timeout("no pid".into()))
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

struct CaseHost {
    node: ChildNode,
    group: String,
    run: String,
    pool: Vec<u32>,
    pre_first: StrMap,
    pre_times: SpanMap,
    pre_follow: StrMap,
    pre_event: u64,
    /// The sample whose `follow` runs twice, as its first try fails.
    retried: Option<String>,
}

impl CaseHost {
    /// Starts the run with these files at the gate: `hold_<task>` keeps a job running after its
    /// end, `fail_<sample>` lets the first try of a `follow` fail.
    async fn start(files: &[&str]) -> TestResult<Self> {
        Self::start_as(files, false).await
    }

    /// Starts the run, as the person who asks or by an automation of the group.
    async fn start_as(files: &[&str], automated: bool) -> TestResult<Self> {
        let node = ChildNode::spawn(CHILD_TEST).await?;
        for s in ["exec/attempts", "gate"] {
            fs::create_dir_all(node.dir.path().join(s))?;
        }
        for file in files {
            fs::write(node.dir.path().join(format!("gate/{file}")), b"1")?;
        }
        let grp = create_group_http(node.base_url(), node.bearer(), "wf-group").await?;
        wait_group_http(node.base_url(), node.bearer(), &grp.group_id).await?;
        let s3 = node.s3(&grp.group_id).await?;
        s3.create_bucket().bucket("results").send().await?;
        let up = json!({"entrypoint": "Snakefile", "files": [{"path": "Snakefile", "content": SNAKEFILE}]});
        let wf_q = json!({"group_id": grp.group_id, "name": "chain", "upload": up});
        let wf = node.api("/compute/workflows", Some(wf_q)).await?;
        let pool = child_coord_pids(node.pid()?);
        let id = &wf["workflow_id"];
        let rq = json!({"group_id": grp.group_id, "workflow_id": id, "version": "1", "values": {}, "output": {"bucket": "results", "prefix": "run/"}});
        let run = if automated {
            start_automation(&node, &grp.group_id, id).await?
        } else {
            let rv = node.api("/compute/workflow-runs", Some(rq)).await?;
            rv["run_id"].as_str().ok_or("run_id")?.into()
        };
        Ok(Self {
            node,
            group: grp.group_id,
            run,
            pool,
            pre_first: StrMap::new(),
            pre_times: SpanMap::new(),
            pre_follow: StrMap::new(),
            pre_event: 0,
            retried: files
                .iter()
                .find_map(|file| file.strip_prefix("fail_").map(Into::into)),
        })
    }

    fn p(&self, rel: &str) -> PathBuf {
        self.node.dir.path().join(rel)
    }

    async fn restart(&mut self, clean: bool, min_live: usize) -> TestResult<()> {
        if clean {
            self.node.stop().await?;
        } else {
            self.node.kill();
        }
        assert!(live_pids(&self.p("exec")).len() >= min_live);
        self.node.open(true).await
    }

    async fn wait_follow(&mut self) -> TestResult<()> {
        let p = format!("/compute/workflow-runs/{}/tasks", self.run);
        wait_until("follow running", WAIT_LIMIT, || async {
            let g = SAMPLES
                .iter()
                .all(|s| self.p(&format!("gate/ready_{s}")).exists());
            g && self.node.api(&p, None).await.ok().is_some_and(|t| {
                let c = |step, st| {
                    items(&t)
                        .iter()
                        .filter(|x| x["step"] == step && x["state"] == st)
                        .count()
                };
                c("first", "succeeded") == 3 && c("follow", "running") == 3
            })
        })
        .await?;
        let (tasks, s3) = (
            self.node.api(&p, None).await?,
            self.node.s3(&self.group).await?,
        );
        for x in items(&tasks).iter().filter(|x| x["step"] == "first") {
            let (b, k) = (
                x["outputs"][0]["bucket"].as_str(),
                x["outputs"][0]["key"].as_str(),
            );
            if let (Some(b), Some(k)) = (b, k) {
                let txt = read_s3_text(&s3, b, k).await?;
                for s in SAMPLES {
                    if txt.starts_with(&format!("first:{s}:")) {
                        self.pre_first.insert(s.into(), txt.clone());
                    }
                }
            }
        }
        self.pre_times = first_times(&tasks);
        assert_eq!(self.pre_times.len(), 3, "first times before stop");
        self.pre_follow = follow_ids(&tasks);
        let r = self
            .node
            .api(&format!("/compute/workflow-runs/{}", self.run), None)
            .await?;
        self.pre_event = r["last_event_id"].as_u64().unwrap_or(0);
        Ok(())
    }

    async fn wait_end(&self, tag: &str) -> TestResult<(Value, Value, Value, Value)> {
        let base = format!("/compute/workflow-runs/{}", self.run);
        wait_until("run end", WAIT_LIMIT, || async {
            self.node.api(&base, None).await.ok().is_some_and(|r| {
                matches!(
                    r["state"].as_str(),
                    Some("succeeded" | "failed" | "cancelled" | "unknown")
                )
            })
        })
        .await?;
        let run = self.node.api(&base, None).await?;
        let tasks = self.node.api(&format!("{base}/tasks"), None).await?;
        let time = self.node.api(&format!("{base}/time"), None).await?;
        println!("{tag} run: {run}\n{tag} tasks: {tasks}\n{tag} time: {time}");
        let tid = tasks["items"][0]["task_id"].as_str().ok_or("tid")?;
        let why = self
            .node
            .api(&format!("{base}/tasks/{tid}/why"), None)
            .await?;
        println!("{tag} why({tid}): {why}");
        Ok((run, tasks, time, why))
    }

    async fn finish(&mut self, tag: &str) -> TestResult<(StrMap, BTreeMap<String, usize>)> {
        for s in SAMPLES {
            fs::write(self.p(&format!("gate/go_{s}")), b"go")?;
        }
        let (run, tasks, time, why) = self.wait_end(tag).await?;
        let (starts, raw) = read_starts(&self.p("exec"))?;
        let post = follow_ids(&tasks);
        println!(
            "{tag} starts: {starts:?} pre={:?} post={post:?}\n{tag} raw:\n{raw}",
            self.pre_follow
        );
        assert_eq!(run["state"], "succeeded", "{run}");
        check_steps(&run, &tasks);
        assert_eq!(first_times(&tasks), self.pre_times, "first times drifted");
        assert!(live_pids(&self.p("exec")).is_empty(), "jobs still running");
        assert!(time["source"].is_string() && why["source"].is_string());
        assert_eq!(starts.get("join"), Some(&1), "{starts:?}");
        let (s3, mut fl) = (self.node.s3(&self.group).await?, StrMap::new());
        for s in SAMPLES {
            assert_eq!(starts.get(&format!("first_{s}")), Some(&1), "{starts:?}");
            let tries = 1 + usize::from(self.retried.as_deref() == Some(s));
            assert_eq!(
                starts.get(&format!("follow_{s}")),
                Some(&tries),
                "{starts:?}"
            );
            let f1 = read_s3_text(&s3, "results", &format!("run/first_{s}.txt")).await?;
            let f2 = read_s3_text(&s3, "results", &format!("run/follow_{s}.txt")).await?;
            println!("{tag} first_{s}={f1} follow_{s}={f2}");
            assert_eq!(self.pre_first.get(s).map(String::as_str), Some(f1.as_str()));
            assert!(f2.starts_with(&format!("follow:{s}:")) && f2.ends_with(&format!(":{f1}")));
            fl.insert(s.into(), f2);
        }
        let joined = read_s3_text(&s3, "results", "run/joined.txt").await?;
        println!("{tag} joined:\n{joined}");
        assert!(joined.starts_with("join:") && SAMPLES.iter().all(|s| joined.contains(&fl[*s])));
        self.node.stop().await?;
        Ok((post, starts))
    }
}

impl Drop for CaseHost {
    fn drop(&mut self) {
        self.node.kill();
        for pid in live_pids(&self.p("exec")) {
            signal(&format!("-{pid}"), "KILL");
        }
    }
}

#[tokio::test]
#[ignore = "needs the aruna-coordinator binary"]
async fn hard_kill_continues() -> TestResult<()> {
    let mut h = CaseHost::start(&[]).await?;
    h.wait_follow().await?;
    h.restart(false, 3).await?;
    h.finish("CASE1").await.map(|_| ())
}

#[tokio::test]
#[ignore = "needs the aruna-coordinator binary"]
async fn clean_stop_continues() -> TestResult<()> {
    let mut h = CaseHost::start(&[]).await?;
    h.wait_follow().await?;
    h.restart(true, 3).await?;
    h.finish("CASE2").await.map(|_| ())
}

#[tokio::test]
#[ignore = "needs the aruna-coordinator binary"]
async fn coord_kill_continues() -> TestResult<()> {
    let mut h = CaseHost::start(&[]).await?;
    h.wait_follow().await?;
    let all = child_coord_pids(h.node.pid()?);
    let tgts: Vec<u32> = all.into_iter().filter(|p| !h.pool.contains(p)).collect();
    assert!(!tgts.is_empty(), "must find run coordinator pid");
    println!("CASE3 killing coordinator: {tgts:?} (pool={:?})", h.pool);
    for pid in tgts {
        signal(&pid.to_string(), "KILL");
    }
    assert!(live_pids(&h.p("exec")).len() >= 3);
    h.finish("CASE3").await.map(|_| ())
}

#[tokio::test]
#[ignore = "needs the aruna-coordinator binary"]
async fn two_stops_continue() -> TestResult<()> {
    let mut h = CaseHost::start(&[]).await?;
    h.wait_follow().await?;
    h.restart(false, 3).await?;
    fs::write(h.p("gate/go_a"), b"go")?;
    let p = format!("/compute/workflow-runs/{}/tasks", h.run);
    wait_until("follow_a", WAIT_LIMIT, || async {
        h.node.api(&p, None).await.ok().is_some_and(|t| {
            items(&t).iter().any(|x| {
                x["state"] == "succeeded" && x["command"].to_string().contains("follow:a:")
            })
        })
    })
    .await?;
    h.restart(false, 2).await?;
    h.finish("CASE4").await.map(|_| ())
}

#[tokio::test]
#[ignore = "needs the aruna-coordinator binary"]
async fn reordered_follow_continues() -> TestResult<()> {
    let mut h = CaseHost::start(&["hold_first_a", "hold_first_b"]).await?;
    for (r, hold) in [("ready_c", "hold_first_b"), ("ready_b", "hold_first_a")] {
        wait_until(r, WAIT_LIMIT, || async {
            h.p(&format!("gate/{r}")).exists()
        })
        .await?;
        fs::remove_file(h.p(&format!("gate/{hold}")))?;
    }
    h.wait_follow().await?;
    h.restart(false, 3).await?;
    // The numbers mostly change here, which `finish` prints; it checks the results either way.
    h.finish("CASE5").await.map(|_| ())
}

#[tokio::test]
#[ignore = "needs the aruna-coordinator binary"]
async fn cancel_after_restart() -> TestResult<()> {
    let mut h = CaseHost::start(&[]).await?;
    h.wait_follow().await?;
    h.restart(false, 3).await?;
    let base = format!("/compute/workflow-runs/{}", h.run);
    let p = format!("{base}/tasks");
    wait_until("follow back", WAIT_LIMIT, || async {
        let ok_ev = h.node.api(&base, None).await.ok().is_some_and(|r| {
            r["last_event_id"]
                .as_u64()
                .is_some_and(|n| n >= h.pre_event + 5)
        });
        ok_ev
            && h.node
                .api(&p, None)
                .await
                .ok()
                .is_some_and(|t| follow_ids(&t).len() == 3)
    })
    .await?;
    let t0 = Instant::now();
    let ack = h
        .node
        .api(
            &format!("/compute/workflow-runs/{}/cancel", h.run),
            Some(json!({})),
        )
        .await?;
    println!("CASE6 cancel: {ack}");
    let (run, tasks, time, why) = h.wait_end("CASE6").await?;
    let (starts, raw) = read_starts(&h.p("exec"))?;
    println!("CASE6 starts: {starts:?}\nCASE6 raw:\n{raw}");
    assert_eq!(run["state"], "cancelled", "{run}");
    wait_until("jobs gone", WAIT_LIMIT, || async {
        live_pids(&h.p("exec")).is_empty()
    })
    .await?;
    println!("CASE6 jobs_gone_ms={}", t0.elapsed().as_millis());
    assert_eq!(first_times(&tasks), h.pre_times, "first times drifted");
    assert!(time["source"].is_string() && why["source"].is_string());
    for s in SAMPLES {
        assert_eq!(starts.get(&format!("first_{s}")), Some(&1), "{starts:?}");
        assert_eq!(starts.get(&format!("follow_{s}")), Some(&1), "{starts:?}");
    }
    assert_eq!(starts.get("join").copied().unwrap_or(0), 0, "{starts:?}");
    h.node.stop().await
}

// A task that failed once is tried again with a job of its own, which survives a break too.
#[tokio::test]
#[ignore = "needs the aruna-coordinator binary"]
async fn retried_follow_continues() -> TestResult<()> {
    let mut h = CaseHost::start(&["fail_a"]).await?;
    h.wait_follow().await?;
    h.restart(false, 3).await?;
    h.finish("CASE8").await.map(|_| ())
}

// A run that an automation started keeps its account over a break, and the automation keeps exactly
// the approved rights. The run still delivers with them when the automation gets others meanwhile.
#[tokio::test]
#[ignore = "needs the aruna-coordinator binary"]
async fn automated_run_continues() -> TestResult<()> {
    let mut h = CaseHost::start_as(&[], true).await?;
    h.wait_follow().await?;
    let list = format!("/compute/automations?group_id={}", h.group);
    let auto = h.node.api(&list, None).await?["items"][0].clone();
    let root = data_path(&h.node, &h.group).await?;
    let base = format!("/compute/workflow-runs/{}", h.run);
    let mut approved = write_rights(&root, "run");
    approved.push(workflow_path(&h.node, &h.group).await?);
    let approved = StrMap::from_iter(approved.into_iter().map(|path| (path, "Write".into())));
    assert_eq!(auto_rights(&h, &auto).await?, approved, "before the break");
    let run = h.node.api(&base, None).await?;
    assert_eq!(run["created_by"], auto["account"], "{run}");

    h.restart(false, 3).await?;
    assert_eq!(auto_rights(&h, &auto).await?, approved, "after the break");
    let later = write_rights(&root, "later");
    let change = json!({
        "expected_revision": h.node.api(&list, None).await?["items"][0]["revision"],
        "spec": automation_spec(&auto["spec"]["stages"][0]["workflow_id"], &later, "later/"),
    });
    let path = format!(
        "/compute/automations/{}",
        auto["automation_id"].as_str().ok_or("id")?
    );
    send(&h.node, Method::PATCH, &path, &change).await?;
    h.node
        .api(&format!("{path}/approve"), Some(json!({})))
        .await?;
    let mut both = approved.clone();
    both.extend(later.into_iter().map(|path| (path, "Write".into())));
    assert_eq!(auto_rights(&h, &auto).await?, both, "after the change");
    let run = h.node.api(&base, None).await?;
    assert_eq!(run["created_by"], auto["account"], "{run}");
    h.finish("CASE7").await.map(|_| ())
}

#[tokio::test]
#[ignore = "spawned by interrupted_run tests"]
async fn node_process() -> TestResult<()> {
    serve_child_node(|dir| {
        Ok(Arc::new(NamespaceBackend {
            root: dir.join("exec"),
            gate: dir.join("gate"),
        }))
    })
    .await
}

/// Lets an automation start the workflow, which may write only below `run/`, and gives its run.
async fn start_automation(node: &ChildNode, group: &str, workflow: &Value) -> TestResult<String> {
    let on = json!({"features": {"automations": {"mode": "scoped", "default": true}}});
    send(node, Method::PUT, "/system/realm/features", &on).await?;
    let own = write_rights(&data_path(node, group).await?, "run");
    let spec = automation_spec(workflow, &own, "run/");
    let wish = json!({"group_id": group, "name": "nightly", "spec": spec});
    let auto = node.api("/compute/automations", Some(wish)).await?;
    let path = format!(
        "/compute/automations/{}",
        auto["automation_id"].as_str().ok_or("id")?
    );
    node.api(&format!("{path}/approve"), Some(json!({})))
        .await?;
    let firing = node.api(&format!("{path}/start"), Some(json!({}))).await?;
    let id = firing["firing_id"].as_str().ok_or("firing_id")?;
    let path = format!("/compute/automation-runs/{id}");
    let seen = Mutex::new(Value::Null);
    let started = async || {
        let firing = node.api(&path, None).await;
        let firing = firing.unwrap_or_else(|error| json!(error.to_string()));
        let run = firing["stages"][0]["receipt"]["workflow_run_id"].as_str();
        let run = run.map(str::to_owned);
        *seen.lock().expect("the last answer") = firing;
        run
    };
    let run = poll_until(WAIT_LIMIT, started).await;
    run.ok_or_else(|| format!("no run of the automation: {seen:?}").into())
}

/// What a run needs to write its results, as the portal asks for it: the group's own path on the
/// node, the folder of the results and all below it.
fn write_rights(root: &str, folder: &str) -> Vec<String> {
    let results = format!("{root}/results/{folder}");
    vec![root.into(), results.clone(), format!("{results}/**")]
}

fn automation_spec(workflow: &Value, write: &[String], prefix: &str) -> Value {
    json!({
        "triggers": [{"kind": "manual"}],
        "stages": [{"name": "chain", "kind": "run", "workflow_id": workflow, "version": 1,
            "output_bucket": "results", "output_prefix": prefix}],
        "scope": {"write": write, "workflows": [{"workflow_id": workflow, "version": 1}]},
    })
}

/// The rights of the automation's role as the group stores them.
async fn auto_rights(h: &CaseHost, auto: &Value) -> TestResult<StrMap> {
    let group = h
        .node
        .api(&format!("/access/groups/{}", h.group), None)
        .await?;
    let roles = group["roles"].as_array().ok_or("roles")?;
    let own = |role: &&Value| role["role_id"] == auto["automation_id"];
    let role = roles.iter().find(own).ok_or("no role of the automation")?;
    assert_eq!(role["assigned_users"], json!([auto["account"]]));
    Ok(serde_json::from_value(role["permissions"].clone())?)
}

async fn group_path(node: &ChildNode, group: &str) -> TestResult<String> {
    let info = node.api(&format!("/access/groups/{group}"), None).await?;
    let realm = info["realm_id"].as_str().ok_or("realm_id")?;
    Ok(format!("/{realm}/g/{group}"))
}

async fn workflow_path(node: &ChildNode, group: &str) -> TestResult<String> {
    Ok(format!("{}/meta/workflows", group_path(node, group).await?))
}

async fn data_path(node: &ChildNode, group: &str) -> TestResult<String> {
    let state = node.api("/system/realm/features/effective", None).await?;
    let id = state["node_id"].as_str().ok_or("node_id")?;
    Ok(format!("{}/data/{id}", group_path(node, group).await?))
}

async fn send(node: &ChildNode, method: Method, path: &str, body: &Value) -> TestResult<()> {
    let url = format!("{}/api/v1{path}", node.base_url());
    let call = reqwest::Client::new().request(method, url).json(body);
    let answer = call.bearer_auth(node.bearer()).send().await?;
    let (status, text) = (answer.status(), answer.text().await?);
    assert!(status.is_success(), "{path} -> {status}: {text}");
    Ok(())
}

fn items(v: &Value) -> &[Value] {
    v["items"].as_array().map_or(&[], Vec::as_slice)
}

fn check_steps(run: &Value, tasks: &Value) {
    let rows = items(tasks);
    assert_eq!(rows.len(), 8, "{tasks}");
    let ids: BTreeSet<_> = rows.iter().filter_map(|x| x["task_id"].as_str()).collect();
    assert_eq!(ids.len(), 8, "duplicate task rows: {tasks}");
    let steps = run["steps"].as_array().map_or(&[][..], Vec::as_slice);
    let tot: u64 = steps.iter().filter_map(|s| s["total"].as_u64()).sum();
    let ok: u64 = steps
        .iter()
        .filter_map(|s| s["counts"]["succeeded"].as_u64())
        .sum();
    assert_eq!((tot, ok), (8, 8), "step counts: {run}");
}

fn first_times(tasks: &Value) -> SpanMap {
    let mut m = SpanMap::new();
    for x in items(tasks).iter().filter(|x| x["step"] == "first") {
        let cmd = x["command"].to_string();
        if let (Some(a), Some(b)) = (x["started_at"].as_str(), x["finished_at"].as_str()) {
            for s in SAMPLES {
                if cmd.contains(&format!("first:{s}:")) {
                    m.insert(s.into(), (a.into(), b.into()));
                }
            }
        }
    }
    m
}

fn follow_ids(tasks: &Value) -> StrMap {
    let mut m = StrMap::new();
    for x in items(tasks) {
        if let Some(id) = x["task_id"].as_str()
            && x["step"] == "follow"
        {
            let cmd = x["command"].to_string();
            for s in SAMPLES {
                if cmd.contains(&format!("follow:{s}:")) {
                    m.insert(s.into(), id.into());
                }
            }
        }
    }
    m
}

fn read_starts(root: &Path) -> TestResult<(BTreeMap<String, usize>, String)> {
    let raw = fs::read_to_string(root.join("starts.log"))?;
    let mut map = BTreeMap::new();
    for l in raw.lines() {
        if let Some((_, k)) = l.split_once('\t') {
            *map.entry(k.into()).or_insert(0) += 1;
        }
    }
    Ok((map, raw))
}

fn live_pids(exec: &Path) -> Vec<u32> {
    fs::read_dir(exec.join("attempts"))
        .into_iter()
        .flatten()
        .flatten()
        .filter_map(|e| {
            let v = nums(&e.path().join("pid"))?;
            pid_live(v[0] as u32, v[1] as u64).then_some(v[0] as u32)
        })
        .collect()
}

fn nums(p: &Path) -> Option<Vec<i64>> {
    fs::read_to_string(p)
        .ok()?
        .split_whitespace()
        .map(|s| s.parse().ok())
        .collect()
}

fn pid_live(pid: u32, ticks: u64) -> bool {
    fs::read_to_string(format!("/proc/{pid}/stat"))
        .ok()
        .is_some_and(|s| {
            let mut f = s.rsplit_once(')').map_or("", |(_, r)| r).split_whitespace();
            !matches!(f.next(), Some("Z" | "X")) && f.nth(18) == Some(&ticks.to_string())
        })
}

fn signal(target: &str, sig: &str) {
    let _ = Command::new("kill")
        .args([&format!("-{sig}"), "--", target])
        .status();
}

fn err(e: impl std::fmt::Display) -> E {
    E::Api(e.to_string())
}
