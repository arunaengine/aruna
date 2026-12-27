//! The run store of a coordinator run: an in-memory run database that answers uwe's reads, and
//! a run log on the host that gets the run start and every change first, in order.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::HashMap;
use std::path::Path;
use std::sync::{Mutex, PoisonError};

use aruna_workflow_contract::message::LiveWorkflowEvent;
use aruna_workflow_contract::preflight::RunLogPage;
use aruna_workflow_contract::{ContractError, HostRpcRequest, HostRpcResult};
use run_database::{
    Attempt, Change, Comparison, DatabaseError, Delivered, EdgeRow, Event, FileRow, ImagePin, Log,
    MarkerRow, MemoryStore, Owner, RemoteFile, Reusable, Run, RunInputs, RunReader, RunStart,
    RunStore, Source, TaskDetail, TaskRow, TimeSpent, Why, now,
};
use serde_json::{Map, Value};
use workflow_graph::ExecutionGraph;

use crate::changes::{LoggedChange, LoggedStart, Relocation, end_runs, replay_pages, timed};
use crate::protocol::RpcClient;

/// Forwards each write to the host before it applies it to its own database, so that the
/// host's run log is never behind what uwe reads back.
pub struct CoordinatorRunStore {
    inner: MemoryStore,
    rpc: RpcClient,
    /// The number of the last change sent; held while a change is on its way, to keep order.
    sequence: Mutex<u64>,
    /// Where a file came from, by the path that a task sees or, without a task, of a delivery.
    places: Mutex<HashMap<(Option<u64>, String), String>>,
    made: Mutex<Made>,
}

/// The deliveries that the engine made in a run, by their targets, in order.
#[derive(Default)]
struct Made {
    targets: HashMap<String, Vec<Delivery>>,
    count: usize,
}

struct Delivery {
    place: usize,
    location: String,
    overwrite: bool,
}

impl Made {
    /// Notes a change. `false` is for a delivery that the engine names and then leaves out, as a
    /// file of this run lies at its target, which `there` tells.
    fn note(&mut self, change: &Change<'_>, there: impl Fn(&Path) -> bool) -> bool {
        let Change::Delivered {
            target,
            location,
            overwrite,
        } = change
        else {
            return true;
        };
        let target = target.trim_end_matches('/');
        if !overwrite && there(Path::new(target)) {
            return false;
        }
        self.count += 1;
        let delivery = Delivery {
            place: self.count,
            location: (*location).to_owned(),
            overwrite: *overwrite,
        };
        let made = self.targets.entry(target.to_owned()).or_default();
        made.push(delivery);
        true
    }

    /// Whether the last delivery that brought the file at a path replaces no file.
    fn keeps(&self, path: &str, there: impl Fn(&Path) -> bool) -> bool {
        let (path, there) = (Path::new(path), &there);
        let brought = path.ancestors().flat_map(|folder| {
            let inside = path.strip_prefix(folder).unwrap_or(path);
            let made = folder.to_str().and_then(|at| self.targets.get(at));
            (made.into_iter().flatten()).filter(move |delivery| {
                folder == path || there(&Path::new(&delivery.location).join(inside))
            })
        });
        let last = brought.max_by_key(|delivery| delivery.place);
        last.is_some_and(|delivery| !delivery.overwrite)
    }

    /// Whether a later folder went over the target. What it left of it lies in that folder.
    fn covered(&self, target: &str) -> bool {
        let last = |at: &Path| Some(self.targets.get(at.to_str()?)?.last()?.place);
        let mut folders = Path::new(target.trim_end_matches('/')).ancestors();
        let own = folders.next().and_then(last);
        folders.filter_map(last).any(|place| Some(place) > own)
    }
}

impl CoordinatorRunStore {
    pub fn new(rpc: RpcClient) -> Result<CoordinatorRunStore, ContractError> {
        Ok(CoordinatorRunStore {
            inner: memory_store()?,
            rpc,
            sequence: Mutex::new(0),
            places: Mutex::default(),
            made: Mutex::default(),
        })
    }

    /// The deliveries that no later folder went over. What is left of the others lies in that folder.
    pub fn counting(&self, mut deliveries: Vec<Delivered>) -> Vec<Delivered> {
        let made = self.made.lock().unwrap_or_else(PoisonError::into_inner);
        deliveries.retain(|item| !made.covered(&item.target));
        deliveries
    }

    /// Whether the file or folder at a path came from a delivery that replaces no file.
    pub fn keeps(&self, path: &str) -> bool {
        let made = self.made.lock().unwrap_or_else(PoisonError::into_inner);
        made.keeps(path, on_disk)
    }

    /// The name of the attempt that made the file at a path; `None` when no task made it. uwe
    /// keeps the files of an attempt in `runs/<run>/<task>/<attempt>/`.
    pub fn maker(&self, run: &str, mut task: Option<u64>, path: &Path) -> Option<String> {
        let places = self.places.lock().unwrap_or_else(PoisonError::into_inner);
        let (kept, mut path) = (format!("/runs/{run}/"), path.to_owned());
        // A file goes through few deliveries, like from a rule to its folder to the results.
        for _ in 0..8 {
            if let Some((_, inside)) = path.to_str()?.split_once(&kept) {
                let mut parts = inside.split('/');
                return Some(format!("{run}-{}-{}", parts.next()?, parts.next()?));
            }
            let from = path.ancestors().find_map(|folder| {
                let place = places.get(&(task, folder.to_str()?.to_owned()))?;
                let inside = path.strip_prefix(folder).ok()?;
                Some(Path::new(place).iter().chain(inside).collect())
            });
            (task, path) = (None, from?);
        }
        None
    }

    /// Loads the recorded runs of a lineage before the run that resumes them starts, with
    /// their workflow where this attempt keeps it. They are in the host's log already, so
    /// nothing is forwarded.
    pub fn replay_log_pages(
        &self,
        pages: &[RunLogPage],
        relocation: &Relocation,
    ) -> Result<(), ContractError> {
        replay_pages(&self.inner, pages, Some(relocation))?;
        end_runs(&self.inner)
    }

    /// Goes on with the log of a run that started before: its changes follow number `last`.
    pub fn follow_changes(&self, last: u64) {
        *self.sequence.lock().unwrap_or_else(PoisonError::into_inner) = last;
    }

    /// Appends the non-file result values of the completed `run` to the host's run log. They go
    /// with the description of its outputs, a change that older versions read, too.
    pub async fn append_results(
        &self,
        run: &str,
        values: Map<String, Value>,
    ) -> Result<(), ContractError> {
        let schema = (self.inner.lock().output_schema(run))
            .map_err(|error| ContractError::internal(format!("read the outputs: {error}")))?;
        let Some(schema) = schema else {
            return Ok(());
        };
        let mut change_json = serde_json::to_value(LoggedChange::Outputs { schema })
            .map_err(|error| ContractError::internal(format!("encode results: {error}")))?;
        change_json["values"] = Value::Object(values);
        let change_json = timed(change_json, now());
        let seq = *self.sequence.lock().unwrap_or_else(PoisonError::into_inner) + 1;
        let request = HostRpcRequest::RunLogAppend {
            seq,
            change_json,
            is_event: false,
        };
        match self.rpc.call(request).await? {
            HostRpcResult::RunLogAck { seq: ack } if ack == seq => {
                *self.sequence.lock().unwrap_or_else(PoisonError::into_inner) = seq;
                Ok(())
            }
            other => Err(ContractError::internal(format!(
                "the host did not keep the run log: unexpected run log answer {other:?}"
            ))),
        }
    }

    fn forward(&self, request: HostRpcRequest) -> Result<(), DatabaseError> {
        let expected = match &request {
            HostRpcRequest::RunLogAppend { seq, .. } => Some(*seq),
            _ => None,
        };
        match self.rpc.call_blocking(request) {
            Ok(HostRpcResult::RunLogAck { seq }) if expected.is_none_or(|sent| sent == seq) => {
                Ok(())
            }
            Ok(other) => Err(host_error(format!("unexpected run log answer {other:?}"))),
            Err(error) => Err(host_error(error.to_string())),
        }
    }
}

/// A new in-memory run database.
pub fn memory_store() -> Result<MemoryStore, ContractError> {
    MemoryStore::new().map_err(|error| ContractError::internal(format!("run database: {error}")))
}

fn on_disk(path: &Path) -> bool {
    path.symlink_metadata().is_ok()
}

fn host_error(message: String) -> DatabaseError {
    DatabaseError::Io(std::io::Error::other(format!(
        "the host did not keep the run log: {message}"
    )))
}

impl RunStore for CoordinatorRunStore {
    fn begin(&self, run: &RunStart) -> Result<(), DatabaseError> {
        let _sending = self.sequence.lock().unwrap_or_else(PoisonError::into_inner);
        let time = now();
        let run_start_json = timed(serde_json::to_value(LoggedStart::from(run))?, time);
        self.forward(HostRpcRequest::RunLogBegin { run_start_json })?;
        self.inner.begin_at(run, time)
    }

    fn apply(&self, run: &str, change: Change<'_>) -> Result<(), DatabaseError> {
        let mut sequence = self.sequence.lock().unwrap_or_else(PoisonError::into_inner);
        let mut made = self.made.lock().unwrap_or_else(PoisonError::into_inner);
        if !made.note(&change, on_disk) {
            return Ok(());
        }
        drop(made);
        let logged = LoggedChange::of(&change);
        let time = now();
        let change_json = timed(serde_json::to_value(&logged)?, time);
        let seq = *sequence + 1;
        let is_event = change.event();
        self.forward(HostRpcRequest::RunLogAppend {
            seq,
            change_json,
            is_event,
        })?;
        *sequence = seq;
        let mut places = self.places.lock().unwrap_or_else(PoisonError::into_inner);
        match &change {
            Change::Requested { task, .. } => places.extend(task.inputs.iter().map(|input| {
                let path = input.path.trim_end_matches('/').to_owned();
                ((Some(task.id.0), path), input.source.clone())
            })),
            Change::Delivered {
                target, location, ..
            } => {
                places.insert((None, (*target).to_owned()), (*location).to_owned());
            }
            _ => {}
        }
        drop(places);
        if let LoggedChange::Marked { task, kind, reason } = logged {
            self.rpc.emit(LiveWorkflowEvent::TaskMarked {
                task_id: task.0,
                kind,
                reason,
            });
        }
        self.inner.apply_at(run, change, time)
    }

    fn reconcile(&self, owner: &Owner, reason: &str) -> Result<bool, DatabaseError> {
        self.inner.reconcile(owner, reason)
    }
}

/// Implements `RunReader` by reading through `$inner`, an expression of `$this`, with the given
/// body for `log`.
macro_rules! reader {
    ($type:ty, $this:ident => $inner:expr, $log:expr) => {
        impl RunReader for $type {
            fn runs(&self, limit: u32) -> Result<Vec<Run>, DatabaseError> {
                let $this = self;
                $inner.runs(limit)
            }
            fn run(&self, id: &str) -> Result<Option<Run>, DatabaseError> {
                let $this = self;
                $inner.run(id)
            }
            fn last_run(
                &self,
                workflow: &str,
                real: bool,
                namespace: Option<&str>,
            ) -> Result<Option<Run>, DatabaseError> {
                let $this = self;
                $inner.last_run(workflow, real, namespace)
            }
            fn lineage(&self, lineage: &str) -> Result<Vec<String>, DatabaseError> {
                let $this = self;
                $inner.lineage(lineage)
            }
            fn cache_namespace(&self, run: &str) -> Result<Option<String>, DatabaseError> {
                let $this = self;
                $inner.cache_namespace(run)
            }
            fn reusable(
                &self,
                runs: &[String],
            ) -> Result<HashMap<String, Reusable>, DatabaseError> {
                let $this = self;
                $inner.reusable(runs)
            }
            fn run_inputs(&self, run: &str) -> Result<Option<RunInputs>, DatabaseError> {
                let $this = self;
                $inner.run_inputs(run)
            }
            fn owner(&self, run: &str) -> Result<Option<Owner>, DatabaseError> {
                let $this = self;
                $inner.owner(run)
            }
            fn tasks(&self, run: &str) -> Result<Vec<TaskRow>, DatabaseError> {
                let $this = self;
                $inner.tasks(run)
            }
            fn task_row(&self, run: &str, task: u64) -> Result<Option<TaskRow>, DatabaseError> {
                let $this = self;
                $inner.task_row(run, task)
            }
            fn task(&self, run: &str, task: u64) -> Result<Option<TaskDetail>, DatabaseError> {
                let $this = self;
                $inner.task(run, task)
            }
            fn task_attempts(&self, run: &str, task: u64) -> Result<Vec<Attempt>, DatabaseError> {
                let $this = self;
                $inner.task_attempts(run, task)
            }
            fn attempts(&self, run: &str) -> Result<Vec<(u64, Attempt)>, DatabaseError> {
                let $this = self;
                $inner.attempts(run)
            }
            fn files(&self, run: &str, task: Option<u64>) -> Result<Vec<FileRow>, DatabaseError> {
                let $this = self;
                $inner.files(run, task)
            }
            fn edges(&self, run: &str) -> Result<Vec<EdgeRow>, DatabaseError> {
                let $this = self;
                $inner.edges(run)
            }
            fn markers(&self, run: &str) -> Result<Vec<MarkerRow>, DatabaseError> {
                let $this = self;
                $inner.markers(run)
            }
            fn log(
                &self,
                run: &str,
                task: u64,
                attempt: u32,
                stream: &str,
            ) -> Result<Option<Log>, DatabaseError> {
                let $this = self;
                let read = $inner.log(run, task, attempt, stream);
                ($log)(read)
            }
            fn events(
                &self,
                run: &str,
                after: i64,
                limit: u32,
            ) -> Result<Vec<Event>, DatabaseError> {
                let $this = self;
                $inner.events(run, after, limit)
            }
            fn last_event(&self, run: &str) -> Result<i64, DatabaseError> {
                let $this = self;
                $inner.last_event(run)
            }
            fn deliveries(&self, run: &str) -> Result<Vec<Delivered>, DatabaseError> {
                let $this = self;
                $inner.deliveries(run)
            }
            fn sources(&self, run: &str) -> Result<Vec<Source>, DatabaseError> {
                let $this = self;
                $inner.sources(run)
            }
            fn remote_files(&self, run: &str) -> Result<Vec<RemoteFile>, DatabaseError> {
                let $this = self;
                $inner.remote_files(run)
            }
            fn images(&self, run: &str) -> Result<Vec<ImagePin>, DatabaseError> {
                let $this = self;
                $inner.images(run)
            }
            fn pins(&self) -> Result<HashMap<String, String>, DatabaseError> {
                let $this = self;
                $inner.pins()
            }
            fn graph(&self, run: &str) -> Result<Option<ExecutionGraph>, DatabaseError> {
                let $this = self;
                $inner.graph(run)
            }
            fn compare(
                &self,
                first: &str,
                second: &str,
            ) -> Result<Option<Comparison>, DatabaseError> {
                let $this = self;
                $inner.compare(first, second)
            }
            fn time_spent(&self, run: &str) -> Result<Option<TimeSpent>, DatabaseError> {
                let $this = self;
                $inner.time_spent(run)
            }
            fn why(&self, run: &str, task: u64) -> Result<Option<Why>, DatabaseError> {
                let $this = self;
                $inner.why(run, task)
            }
            fn replays_of(&self, run: &str, task: u64) -> Result<Vec<Run>, DatabaseError> {
                let $this = self;
                $inner.replays_of(run, task)
            }
            fn producers(&self, location: &str) -> Result<Vec<(String, FileRow)>, DatabaseError> {
                let $this = self;
                $inner.producers(location)
            }
            fn chains(&self, workflow: &str) -> Result<HashMap<String, u64>, DatabaseError> {
                let $this = self;
                $inner.chains(workflow)
            }
        }
    };
}

type LogRead = Result<Option<Log>, DatabaseError>;

reader!(CoordinatorRunStore, this => this.inner, |read: LogRead| read);

/// Replayed runs for reports. Their deferred logs lay in the store of the attempt that ran
/// them, which is gone, so a log shows its size and digest; the node keeps the text.
pub struct ReportReader {
    pub store: MemoryStore,
}

reader!(ReportReader, this => this.store, |read: LogRead| {
    read.map(|log| {
        log.map(|log| Log {
            location: None,
            ..log
        })
    })
});

#[cfg(test)]
mod tests {
    use super::*;

    // The real files decide, as the engine delivers them: a later folder goes over what lies there,
    // and a merge leaves the files that it does not bring.
    #[test]
    fn last_bringer_decides() {
        let root = tempfile::tempdir().unwrap();
        let mut made = Made::default();
        let mut deliver = |target: &str, files: &[&str], overwrite: bool| {
            let location = root.path().join(format!("task-{}", made.count));
            for file in files {
                let file = location.join(file);
                std::fs::create_dir_all(file.parent().unwrap()).unwrap();
                std::fs::write(file, "text").unwrap();
            }
            let change = Change::Delivered {
                target,
                location: location.to_str().unwrap(),
                overwrite,
            };
            // Only `/out/there` is on the disk before its delivery.
            made.note(&change, |target| target == Path::new("/out/there"))
        };
        assert!(deliver("/out/there", &[], true));
        assert!(!deliver("/out/there", &[], false), "the first file stays");
        assert!(deliver("/out/kept/", &["a", "b"], false));
        assert!(deliver("/out/kept/b", &[], true));
        assert!(deliver("/out/all/sub", &["old", "both"], false));
        assert!(deliver("/out/all/again", &[], false));
        assert!(deliver("/out/all-kept", &[], false));
        assert!(deliver("/out/all", &["sub/both", "sub/new"], true));
        assert!(deliver("/out/all/again", &[], true));

        for (path, kept) in [
            ("/out/there", false),
            ("/out/kept/a", true),
            ("/out/kept/b", false),
            ("/out/all/sub/old", true),
            ("/out/all/sub/both", false),
            ("/out/all/sub/new", false),
            ("/out/all/again", false),
            ("/out/all-kept", true),
            ("/elsewhere", false),
        ] {
            assert_eq!(made.keeps(path, on_disk), kept, "{path}");
        }
        for (target, covered) in [
            ("/out/all/sub", true),
            ("/out/all/again", false),
            ("/out/all", false),
            ("/out/all-kept", false),
            ("/out/kept/b", false),
            ("/out/kept", false),
        ] {
            assert_eq!(made.covered(target), covered, "{target}");
        }
    }
}
