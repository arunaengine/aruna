//! The JSON form of uwe's run start and run changes, as the run log of the node keeps them, and
//! the replay of recorded run log pages into an in-memory run database.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::HashMap;
use std::path::PathBuf;

use aruna_workflow_contract::ContractError;
use aruna_workflow_contract::preflight::{RunLogEntry, RunLogPage};
use run_database::{Change, MemoryStore, RemoteFile, RunReader, RunStart, Source, SourceKind, now};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use workflow_graph::{Edge, Language, Outcome, Task, TaskId};

/// The key of a record's time, beside the fields of the start or the change.
const TIME_KEY: &str = "time";

/// The start record of a run, field by field as `RunStart` holds it.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct LoggedStart {
    pub id: String,
    pub resumes: Option<String>,
    pub workflow: String,
    pub language: Language,
    pub revision: Option<String>,
    pub arguments: Vec<String>,
    pub parameters: Vec<(String, String)>,
    pub executor: String,
    pub simulated: bool,
    pub store: Option<String>,
    pub program: Option<String>,
    pub launch: Option<String>,
    pub workflow_folder: Option<String>,
    pub repeats: Option<String>,
}

/// One change of a run, owning what `Change` borrows.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "change", rename_all = "snake_case")]
pub enum LoggedChange {
    Requested {
        task: Box<Task>,
        edges: Vec<Edge>,
    },
    Started {
        task: TaskId,
        attempt: u32,
    },
    Finished {
        outcome: Box<Outcome>,
        attempt: u32,
        retried: bool,
    },
    Validated {
        task: TaskId,
        attempt: u32,
        accepted: bool,
    },
    Reused {
        task: TaskId,
        attempt: u32,
        source: String,
    },
    Marked {
        task: TaskId,
        kind: String,
        reason: String,
    },
    Inputs {
        schema: Value,
        values: Value,
    },
    Document {
        path: String,
        digest: String,
    },
    CacheNamespace {
        namespace: String,
    },
    Outputs {
        schema: Value,
    },
    Sources {
        sources: Vec<LoggedSource>,
    },
    RemoteFiles {
        files: Vec<LoggedRemote>,
    },
    Delivered {
        target: String,
        location: String,
        /// Whether the file may replace one that is there already; an older log leaves it out.
        #[serde(default = "replaces", skip_serializing_if = "Clone::clone")]
        overwrite: bool,
    },
    Replays {
        run: String,
        task: u64,
    },
    Ended {
        error: Option<String>,
        stopped: bool,
    },
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct LoggedSource {
    pub workflow: bool,
    pub path: String,
    pub digest: String,
    pub size: u64,
    pub executable: bool,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct LoggedRemote {
    pub address: String,
    pub digest: String,
    pub size: u64,
    pub fetched: i64,
    pub version: Option<String>,
}

impl From<&RunStart> for LoggedStart {
    fn from(start: &RunStart) -> LoggedStart {
        LoggedStart {
            id: start.id.clone(),
            resumes: start.resumes.clone(),
            workflow: start.workflow.clone(),
            language: start.language,
            revision: start.revision.clone(),
            arguments: start.arguments.clone(),
            parameters: start.parameters.clone(),
            executor: start.executor.clone(),
            simulated: start.simulated,
            store: start.store.clone(),
            program: start.program.clone(),
            launch: start.launch.clone(),
            workflow_folder: start.workflow_folder.clone(),
            repeats: start.repeats.clone(),
        }
    }
}

impl From<LoggedStart> for RunStart {
    fn from(start: LoggedStart) -> RunStart {
        RunStart {
            id: start.id,
            resumes: start.resumes,
            workflow: start.workflow,
            language: start.language,
            revision: start.revision,
            arguments: start.arguments,
            parameters: start.parameters,
            executor: start.executor,
            simulated: start.simulated,
            store: start.store,
            program: start.program,
            launch: start.launch,
            workflow_folder: start.workflow_folder,
            repeats: start.repeats,
        }
    }
}

impl LoggedChange {
    pub fn of(change: &Change<'_>) -> LoggedChange {
        match *change {
            Change::Requested { task, edges } => LoggedChange::Requested {
                task: Box::new(task.clone()),
                edges: edges.to_vec(),
            },
            Change::Started { task, attempt } => LoggedChange::Started { task, attempt },
            Change::Finished {
                outcome,
                attempt,
                retried,
            } => LoggedChange::Finished {
                outcome: Box::new(outcome.clone()),
                attempt,
                retried,
            },
            Change::Validated {
                task,
                attempt,
                accepted,
            } => LoggedChange::Validated {
                task,
                attempt,
                accepted,
            },
            Change::Reused {
                task,
                attempt,
                source,
            } => LoggedChange::Reused {
                task,
                attempt,
                source: source.to_owned(),
            },
            Change::Marked { task, kind, reason } => LoggedChange::Marked {
                task,
                kind: kind.to_owned(),
                reason: reason.to_owned(),
            },
            Change::Inputs { schema, values } => LoggedChange::Inputs {
                schema: schema.clone(),
                values: values.clone(),
            },
            Change::Document { path, digest } => LoggedChange::Document {
                path: path.to_owned(),
                digest: digest.to_owned(),
            },
            Change::CacheNamespace(namespace) => LoggedChange::CacheNamespace {
                namespace: namespace.to_owned(),
            },
            Change::Outputs { schema } => LoggedChange::Outputs {
                schema: schema.clone(),
            },
            Change::Sources(sources) => LoggedChange::Sources {
                sources: sources.iter().map(LoggedSource::from).collect(),
            },
            Change::RemoteFiles(files) => LoggedChange::RemoteFiles {
                files: files.iter().map(LoggedRemote::from).collect(),
            },
            Change::Delivered {
                target,
                location,
                overwrite,
            } => LoggedChange::Delivered {
                target: target.to_owned(),
                location: location.to_owned(),
                overwrite,
            },
            Change::Replays { run, task } => LoggedChange::Replays {
                run: run.to_owned(),
                task,
            },
            Change::Ended { error, stopped } => LoggedChange::Ended {
                error: error.map(str::to_owned),
                stopped,
            },
        }
    }

    /// Applies the change, made at `time`, to a store, borrowing what `Change` needs from this
    /// record.
    pub fn apply_to(&self, store: &MemoryStore, run: &str, time: i64) -> Result<(), ContractError> {
        let sources: Vec<Source>;
        let files: Vec<RemoteFile>;
        let change = match self {
            LoggedChange::Requested { task, edges } => Change::Requested { task, edges },
            LoggedChange::Started { task, attempt } => Change::Started {
                task: *task,
                attempt: *attempt,
            },
            LoggedChange::Finished {
                outcome,
                attempt,
                retried,
            } => Change::Finished {
                outcome,
                attempt: *attempt,
                retried: *retried,
            },
            LoggedChange::Validated {
                task,
                attempt,
                accepted,
            } => Change::Validated {
                task: *task,
                attempt: *attempt,
                accepted: *accepted,
            },
            LoggedChange::Reused {
                task,
                attempt,
                source,
            } => Change::Reused {
                task: *task,
                attempt: *attempt,
                source,
            },
            LoggedChange::Marked { task, kind, reason } => Change::Marked {
                task: *task,
                kind,
                reason,
            },
            LoggedChange::Inputs { schema, values } => Change::Inputs { schema, values },
            LoggedChange::Document { path, digest } => Change::Document { path, digest },
            LoggedChange::CacheNamespace { namespace } => Change::CacheNamespace(namespace),
            LoggedChange::Outputs { schema } => Change::Outputs { schema },
            LoggedChange::Sources { sources: logged } => {
                sources = logged.iter().map(Source::from).collect();
                Change::Sources(&sources)
            }
            LoggedChange::RemoteFiles { files: logged } => {
                files = logged.iter().map(RemoteFile::from).collect();
                Change::RemoteFiles(&files)
            }
            LoggedChange::Delivered {
                target,
                location,
                overwrite,
            } => Change::Delivered {
                target,
                location,
                overwrite: *overwrite,
            },
            LoggedChange::Replays { run, task } => Change::Replays { run, task: *task },
            LoggedChange::Ended { error, stopped } => Change::Ended {
                error: error.as_deref(),
                stopped: *stopped,
            },
        };
        store.apply_at(run, change, time).map_err(replay_error)
    }
}

impl From<&Source> for LoggedSource {
    fn from(source: &Source) -> LoggedSource {
        LoggedSource {
            workflow: source.kind == SourceKind::Workflow,
            path: source.path.clone(),
            digest: source.digest.clone(),
            size: source.size,
            executable: source.executable,
        }
    }
}

impl From<&LoggedSource> for Source {
    fn from(source: &LoggedSource) -> Source {
        Source {
            kind: match source.workflow {
                true => SourceKind::Workflow,
                false => SourceKind::Named,
            },
            path: source.path.clone(),
            digest: source.digest.clone(),
            size: source.size,
            executable: source.executable,
        }
    }
}

impl From<&RemoteFile> for LoggedRemote {
    fn from(file: &RemoteFile) -> LoggedRemote {
        LoggedRemote {
            address: file.address.clone(),
            digest: file.digest.clone(),
            size: file.size,
            fetched: file.fetched,
            version: file.version.clone(),
        }
    }
}

impl From<&LoggedRemote> for RemoteFile {
    fn from(file: &LoggedRemote) -> RemoteFile {
        RemoteFile {
            address: file.address.clone(),
            digest: file.digest.clone(),
            size: file.size,
            fetched: file.fetched,
            version: file.version.clone(),
        }
    }
}

/// Where the workflows of replayed runs lie now. Every coordinator attempt writes its workflow
/// to `<root>/workflow` of a folder of its own, and uwe resumes and compares only runs of the
/// same workflow path, so replayed runs move to one root.
pub struct Relocation {
    pub root: PathBuf,
}

impl Relocation {
    /// Moves the folders of a recorded run from its attempt's root to this one.
    fn apply(&self, start: &mut LoggedStart) {
        let folder = (start.workflow_folder.as_deref())
            .and_then(|folder| folder.strip_suffix("/workflow"))
            .or_else(|| {
                start
                    .workflow
                    .find("/workflow/")
                    .map(|end| &start.workflow[..end])
            });
        let Some(old) = folder.map(str::to_owned) else {
            return;
        };
        let new = self.root.to_string_lossy();
        let moved = |path: &mut String| {
            if let Some(rest) = path.strip_prefix(&old) {
                *path = format!("{new}{rest}");
            }
        };
        moved(&mut start.workflow);
        for path in [
            &mut start.workflow_folder,
            &mut start.launch,
            &mut start.store,
        ] {
            if let Some(path) = path.as_mut() {
                moved(path);
            }
        }
    }
}

/// How often `run` starts in its log, as it starts again after its coordinator broke off, and
/// the number of its last change.
pub fn logged_starts(run: &str, pages: &[RunLogPage]) -> (usize, u64) {
    let (mut own, mut starts, mut last) = (false, 0, 0);
    for entry in pages.iter().flat_map(|page| &page.entries) {
        match entry {
            RunLogEntry::Begin { run_start_json } => {
                own = run_start_json["id"] == run;
                starts += usize::from(own);
            }
            RunLogEntry::Change { seq, .. } if own => last = *seq,
            RunLogEntry::Change { .. } => {}
        }
    }
    (starts, last)
}

/// The start of a run that its records keep, counted from 1: the last one that succeeded, or else
/// the last of those that finished the most tasks.
fn kept_start(run: &str, pages: &[RunLogPage]) -> usize {
    let (mut own, mut start, mut done) = (false, 0, 0);
    let (mut kept, mut most) = (0, 0);
    for entry in pages.iter().flat_map(|page| &page.entries) {
        match entry {
            RunLogEntry::Begin { run_start_json } => {
                own = run_start_json["id"] == run;
                start += usize::from(own);
                done = 0;
            }
            RunLogEntry::Change { change_json, .. } if own => {
                match change_json["change"].as_str() {
                    Some("ended")
                        if change_json["error"].is_null() && change_json["stopped"] != true =>
                    {
                        done = usize::MAX;
                    }
                    // The tasks that a stop cut off are reported as finished, too.
                    Some("finished")
                        if change_json["retried"] != true
                            && change_json["outcome"]["error"] != "cancelled" =>
                    {
                        done += 1;
                    }
                    _ => {}
                }
            }
            RunLogEntry::Change { .. } => {}
        }
        if own && done >= most {
            (kept, most) = (start, done);
        }
    }
    kept
}

/// The pages of the runs that `run` resumes, which come before its own.
pub fn lineage_pages<'a>(run: &str, pages: &'a [RunLogPage]) -> &'a [RunLogPage] {
    let own = pages.iter().position(|page| {
        page.entries.iter().any(|entry| match entry {
            RunLogEntry::Begin { run_start_json } => run_start_json["id"] == run,
            RunLogEntry::Change { .. } => false,
        })
    });
    &pages[..own.unwrap_or(pages.len())]
}

/// Marks the runs without a recorded end as stopped: their coordinators broke off, and uwe
/// resumes no run that still runs.
pub fn end_runs(store: &MemoryStore) -> Result<(), ContractError> {
    let runs = store.runs(u32::MAX).map_err(replay_error)?;
    for run in runs.iter().filter(|run| run.state == "running") {
        let ended = Change::Ended {
            error: Some("the coordinator broke off"),
            stopped: true,
        };
        (store.apply_at(&run.id, ended, run.started)).map_err(replay_error)?;
    }
    Ok(())
}

/// Fills a store with recorded runs, page by page in log order. A change belongs to the run
/// of the last start record before it. Of a run that started again only [`kept_start`] counts.
pub fn replay_pages(
    store: &MemoryStore,
    pages: &[RunLogPage],
    relocation: Option<&Relocation>,
) -> Result<(), ContractError> {
    // How often each run started so far.
    let mut started: HashMap<String, usize> = HashMap::new();
    let mut skipped = false;
    let starts = pages.iter().flat_map(|page| &page.entries);
    let starts = starts.filter_map(|entry| match entry {
        RunLogEntry::Begin { run_start_json } => run_start_json[TIME_KEY].as_i64(),
        RunLogEntry::Change { .. } => None,
    });
    // A run without times ran before every run of its lineage that has them.
    let untimed = starts.min().map(|first| first - 1);
    let logged_time = |record: &Value| {
        let time = record[TIME_KEY].as_i64().or(untimed);
        time.unwrap_or_else(now)
    };
    let mut run: Option<String> = None;
    let mut last_seq: Option<u64> = None;
    for entry in pages.iter().flat_map(|page| &page.entries) {
        match entry {
            RunLogEntry::Begin { run_start_json } => {
                let mut start: LoggedStart = serde_json::from_value(run_start_json.clone())
                    .map_err(|error| invalid_log(format!("a run start: {error}")))?;
                if let Some(relocation) = relocation {
                    relocation.apply(&mut start);
                }
                let count = started.entry(start.id.clone()).or_default();
                *count += 1;
                skipped = *count != kept_start(&start.id, pages);
                if skipped {
                    // Its end is no end of the run replayed before it.
                    run = run.filter(|run| *run == start.id);
                    continue;
                }
                // The run it resumes may be deleted, or have its pages elsewhere.
                if let Some(source) = &start.resumes
                    && store.run(source).map_err(replay_error)?.is_none()
                {
                    start.resumes = None;
                }
                store
                    .begin_at(&RunStart::from(start.clone()), logged_time(run_start_json))
                    .map_err(replay_error)?;
                run = Some(start.id);
                last_seq = None;
            }
            RunLogEntry::Change { change_json, .. } if skipped => {
                // The end of a later start is the end of the run, also when it finished less.
                if change_json["change"] == "ended"
                    && let Some(run) = run.as_deref()
                {
                    let change: LoggedChange = serde_json::from_value(change_json.clone())
                        .map_err(|error| invalid_log(format!("the end of {run}: {error}")))?;
                    change.apply_to(store, run, logged_time(change_json))?;
                }
            }
            RunLogEntry::Change { seq, change_json } => {
                let current = run
                    .as_deref()
                    .ok_or_else(|| invalid_log("a change before the start of its run".into()))?;
                if last_seq.is_some_and(|last| *seq <= last) {
                    return Err(invalid_log(format!("change {seq} is out of order")));
                }
                last_seq = Some(*seq);
                let change: LoggedChange = serde_json::from_value(change_json.clone())
                    .map_err(|error| invalid_log(format!("change {seq}: {error}")))?;
                change.apply_to(store, current, logged_time(change_json))?;
            }
        }
    }
    Ok(())
}

/// Adds to a record of the run log when it was made, in milliseconds since the Unix epoch.
pub fn timed(mut record: Value, time: i64) -> Value {
    record[TIME_KEY] = time.into();
    record
}

/// Whether every run in the pages has its times; logs from before `timed` have none.
pub fn has_times(pages: &[RunLogPage]) -> bool {
    let mut entries = pages.iter().flat_map(|page| &page.entries);
    entries.all(|entry| match entry {
        RunLogEntry::Begin { run_start_json } => run_start_json[TIME_KEY].is_i64(),
        RunLogEntry::Change { .. } => true,
    })
}

fn replaces() -> bool {
    true
}

fn invalid_log(message: String) -> ContractError {
    ContractError::invalid(format!("the run log does not replay: {message}"))
}

fn replay_error(error: run_database::DatabaseError) -> ContractError {
    ContractError::invalid(format!("the run log does not replay: {error}"))
}

#[cfg(test)]
mod tests {
    use serde_json::json;
    use workflow_graph::TaskError;

    use super::*;

    fn page(entries: &[(&str, bool)]) -> RunLogPage {
        let entries = entries.iter().enumerate().map(|(seq, (kind, retried))| {
            let seq = seq as u64;
            if let Some(end) = kind.strip_prefix("finished") {
                let error = (end == " cancelled").then_some(TaskError::Cancelled);
                let outcome = Box::new(Outcome {
                    error,
                    ..Outcome::default()
                });
                let (attempt, retried) = (1, *retried);
                let change = LoggedChange::Finished {
                    outcome,
                    attempt,
                    retried,
                };
                let change_json = serde_json::to_value(change).expect("JSON");
                return RunLogEntry::Change { seq, change_json };
            }
            match kind.strip_prefix("run-") {
                Some(_) => RunLogEntry::Begin {
                    run_start_json: json!({ "id": kind }),
                },
                None => RunLogEntry::Change {
                    seq,
                    change_json: json!({ "change": kind, "error": null, "stopped": retried }),
                },
            }
        });
        RunLogPage {
            entries: entries.collect(),
        }
    }

    // The end of a start that does not count ends its own run, also when it comes last, and never
    // the run that was replayed before.
    #[test]
    fn ends_own_run() {
        let begin = |id: &str| RunLogEntry::Begin {
            run_start_json: json!({
                "id": id, "workflow": "w", "language": Language::Snakemake, "arguments": [],
                "parameters": [], "executor": "e", "simulated": false, "time": 1,
            }),
        };
        let end = |seq, stopped: bool| RunLogEntry::Change {
            seq,
            change_json: json!({ "change": "ended", "error": null, "stopped": stopped }),
        };
        let first = [begin("run-0"), end(1, false)];
        let states = |own: Vec<RunLogEntry>| {
            let store = MemoryStore::new().expect("a store");
            let entries = first.iter().cloned().chain(own).collect();
            replay_pages(&store, &[RunLogPage { entries }], None).expect("replays");
            ["run-0", "run-1"].map(|id| store.run(id).unwrap().expect("the run").state)
        };
        let stopped_first = vec![begin("run-1"), end(1, true), begin("run-1"), end(2, false)];
        assert_eq!(states(stopped_first), ["succeeded", "succeeded"]);
        let stopped_last = vec![begin("run-1"), end(1, false), begin("run-1"), end(2, true)];
        assert_eq!(states(stopped_last), ["succeeded", "stopped"]);
    }

    // A later start that broke off or was stopped early hides nothing of an earlier one, and the
    // start that succeeded counts even when an earlier one tried its tasks more often.
    #[test]
    fn keeps_fullest_start() {
        let done = ("finished", false);
        let source = page(&[("run-0", false), done, ("ended", false)]);
        let first = page(&[("run-1", false), done, ("finished", true), done]);
        let early = page(&[("run-1", false), ("finished", true)]);
        let stopped = page(&[("run-1", false), done, ("ended", true)]);
        let cut = ("finished cancelled", false);
        let cut_off = page(&[("run-1", false), done, cut, cut, ("ended", true)]);
        let ended = page(&[("run-1", false), done, ("ended", false)]);
        let kept = |last: &RunLogPage| {
            let pages = [source.clone(), first.clone(), last.clone()];
            assert_eq!(lineage_pages("run-1", &pages), &pages[..1]);
            kept_start("run-1", &pages)
        };
        assert_eq!((kept(&early), kept(&stopped), kept(&cut_off)), (1, 1, 1));
        assert_eq!((kept(&first), kept(&ended)), (2, 2));
    }
}
