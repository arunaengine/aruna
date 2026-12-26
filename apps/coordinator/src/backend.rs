//! The task backend of a coordinator run: every attempt becomes a `StartTask` call that the node
//! runs as a child job, and its answer becomes the scratch folder that uwe reads results from.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::HashMap;
use std::path::{Component, Path, PathBuf};
use std::sync::{Arc, Mutex, PoisonError};

use aruna_workflow_contract::host::{
    DirectInput, DirectoryFile, ExpectedOutput, STDOUT_FILE, SavedResults, SecretPlaceholder,
    StagedFile, StartTask, TaskFinished, TaskFolders, TaskOutput, TaskResources,
};
use aruna_workflow_contract::settings::ArunaStepSettings;
use aruna_workflow_contract::{ContractError, HostRpcRequest, HostRpcResult, MAX_UPLOAD_BYTES};
use executor::manifest::Collected;
use executor::wrapper::{self, Folders};
use executor::{
    BoxFuture, CONTROL, CancellationToken, DynBackend, ExecutorError, Finished, Job, OrphansResult,
    Staged, Usage, WORK,
};
use task_model::{EnvironmentValue, KeptResults};
use uwe::run::SECRET_NAMES;

use crate::composed::{StepMatch, settings_for};
use crate::protocol::RpcClient;
use crate::run_store::CoordinatorRunStore;
use crate::runner::match_fetched;
use crate::storage::{self, served};

/// Where the wrapper finds its folders inside the task container.
pub const WORK_FOLDER: &str = "/uwe/work";
pub const CONTROL_FOLDER: &str = "/uwe/control";
pub const HOME_FOLDER: &str = "/uwe/home";
/// The scheme of the addresses that inputs only the coordinator held are uploaded to.
pub const STAGING_SCHEME: &str = "aruna-staging://";

/// The addresses of downloaded task outputs by `(size, sha256)` and the attempt that made them, as
/// files of equal content can have different placement policies.
pub type FetchedFiles = Arc<Mutex<HashMap<(u64, [u8; 32]), HashMap<String, String>>>>;

pub struct CoordinatorBackend {
    rpc: RpcClient,
    run: String,
    /// Where each attempt gets the scratch folder that uwe reads its results from.
    scratch: PathBuf,
    steps: Vec<StepMatch>,
    secrets: Vec<SecretPlaceholder>,
    /// Whether the node copies a file from another node for a task.
    gathers: bool,
    store: Arc<CoordinatorRunStore>,
    fetched: FetchedFiles,
}

/// The parts of an attempt name, `<run>-<step>-<task>-<attempt>`.
#[derive(Debug, PartialEq, Eq)]
struct AttemptName {
    step: String,
    task: Option<u64>,
    attempt: u32,
}

impl CoordinatorBackend {
    pub fn new(
        rpc: RpcClient,
        run: String,
        scratch: PathBuf,
        steps: Vec<StepMatch>,
        secrets: Vec<SecretPlaceholder>,
        gathers: bool,
        store: Arc<CoordinatorRunStore>,
    ) -> CoordinatorBackend {
        CoordinatorBackend {
            rpc,
            run,
            scratch,
            steps,
            secrets,
            gathers,
            store,
            fetched: Arc::new(Mutex::new(HashMap::new())),
        }
    }

    /// Shared map of downloaded task output content hashes to their remote addresses.
    pub fn fetched_files(&self) -> FetchedFiles {
        Arc::clone(&self.fetched)
    }

    /// The scratch folder that a file was read into, `<attempt>-<random>`, tells who made it.
    fn note_fetched(&self, done: &storage::Downloaded, address: &str, local: &Path) {
        let folder = (local.strip_prefix(&self.scratch).ok())
            .and_then(|path| path.iter().next()?.to_str()?.rsplit_once('-'));
        let pinned = pinned_address(address, done.version.as_deref());
        let (Some((maker, _)), Some(immutable)) = (folder, pinned) else {
            return;
        };
        let mut guard = self.fetched.lock().unwrap_or_else(PoisonError::into_inner);
        let made = guard.entry((done.size, done.sha256)).or_default();
        made.insert(maker.to_owned(), immutable);
    }

    async fn run_attempt(
        &self,
        job: Job<'_>,
        cancel: &CancellationToken,
    ) -> Result<Finished, ExecutorError> {
        if cancel.is_cancelled() {
            return Err(ExecutorError::Cancelled);
        }
        if job.spec.containers.len() > 1 {
            return Err(ExecutorError::Unsupported(
                "Aruna runs one container per task; this task has several".into(),
            ));
        }
        let name = parse_name(&self.run, job.name);
        let request = self.start_request(job, &name).await?;
        if cancel.is_cancelled() {
            return Err(ExecutorError::Cancelled);
        }
        let mut expected = request.expected_outputs.iter();
        let prints = expected.any(|output| output.pattern == STDOUT_FILE);
        let started = self.rpc.call(HostRpcRequest::StartTask(Box::new(request)));
        // The start is polled first and so sent first: the host never cancels an unknown task.
        let answer = tokio::select! {
            biased;
            answer = started => answer,
            () = cancel.cancelled() => {
                let stop = HostRpcRequest::CancelTask { name: job.name.to_owned() };
                if let Err(error) = self.rpc.call(stop).await {
                    tracing::warn!(%error, task = job.name, "the host did not cancel the task");
                }
                return Err(ExecutorError::Cancelled);
            }
        };
        let mut finished = match answer {
            Ok(HostRpcResult::TaskFinished(finished)) => *finished,
            Ok(other) => return Err(engine_error(format!("unexpected answer {other:?}"))),
            Err(ContractError::Cancelled { .. }) => return Err(ExecutorError::Cancelled),
            Err(error) => return Err(engine_error(error.to_string())),
        };
        if finished.cancelled {
            return Err(ExecutorError::Cancelled);
        }
        if let Some(error) = &finished.error {
            match (finished.retryable, finished.exit_code) {
                (true, _) => return Err(engine_error(error.clone())),
                (false, None) => return Err(ExecutorError::Unsupported(error.clone())),
                // A killed task has a code, so the rules of its workflow say what comes next.
                (false, Some(_)) => finished.stderr_tail.extend(format!("{error}\n").bytes()),
            }
        }
        self.collect(job.name, finished, prints).await
    }

    /// The call that runs an attempt: wrapper, inputs by address, uploads of local inputs,
    /// output patterns, size and the step's Aruna settings.
    async fn start_request(
        &self,
        job: Job<'_>,
        name: &AttemptName,
    ) -> Result<StartTask, ExecutorError> {
        let spec = job.spec;
        let (clean, secret_placeholders) = extract_secrets(&self.secrets, spec)?;
        let task_key_seed = task_key_seed(spec, &clean, &secret_placeholders)?;
        let spec_json = serde_json::to_value(&clean)
            .map_err(|error| ExecutorError::Unsupported(error.to_string()))?;
        let folders = Folders {
            work: WORK_FOLDER,
            control: CONTROL_FOLDER,
            home: HOME_FOLDER,
            outbox: "",
            owner: "",
        };
        // Only Nextflow reads what a task prints, and only its tasks have this script. The node
        // keeps nothing that a task with secrets prints.
        let prints = secret_placeholders.is_empty()
            && (clean.inputs.iter()).any(|input| input.path == ".command.sh");
        let script = task_script(&clean, &folders, prints);
        let settings = settings_for(&self.steps, &name.step).map_err(ExecutorError::Unsupported)?;
        let placement = job.placement;
        let mut resources = TaskResources {
            cpus: placement.cpus,
            memory_bytes: placement.memory_bytes,
            disk_bytes: placement.disk_bytes,
            time_seconds: placement.time_seconds,
            gpus: (placement.accelerators.iter()).map(|gpu| gpu.count).sum(),
        };
        let mut site = placement.executor.clone();
        let mut network_allowed = !placement.offline;
        if let Some(settings) = &settings {
            apply_settings(settings, &mut resources, &mut site, &mut network_allowed);
        }
        let direct_inputs = (job.staging.direct.iter())
            .map(|direct| {
                let raw = match direct.reference.url.is_empty() {
                    false => direct.reference.url.as_str(),
                    true => direct.source.as_str(),
                };
                DirectInput {
                    path: direct.path.clone(),
                    address: storage::normalize_address(raw),
                    digest: direct.digest.to_string(),
                    size: direct.size,
                    executable: direct.executable,
                    aruna_id: direct.reference.aruna_id.clone(),
                    endpoints: direct.endpoints.clone(),
                }
            })
            .collect();
        let staged_files = self.stage_inputs(job).await?;
        Ok(StartTask {
            task_key_seed,
            step_id: name.step.clone(),
            task_id: name.task,
            attempt: name.attempt,
            name: job.name.to_owned(),
            spec_json,
            command_wrapper_bytes: script.into_bytes(),
            folders: TaskFolders {
                work: WORK_FOLDER.into(),
                control: CONTROL_FOLDER.into(),
                home: HOME_FOLDER.into(),
            },
            image: spec.image.as_ref().map(|image| image.reference.clone()),
            resources,
            site,
            network_allowed,
            direct_inputs,
            staged_files,
            expected_outputs: (spec.outputs.iter().map(|rule| rule.pattern.as_str()))
                .chain(prints.then_some(STDOUT_FILE))
                .map(|pattern| ExpectedOutput {
                    pattern: pattern.to_owned(),
                })
                .collect(),
            secret_placeholders,
            step_settings: settings,
            saved_results: match job.placement.kept_results {
                KeptResults::Use => SavedResults::Use,
                KeptResults::Replace => SavedResults::Replace,
                KeptResults::Ignore => SavedResults::Ignore,
            },
        })
    }

    /// Uploads the inputs that are files of this machine, so that the node can place them.
    async fn stage_inputs(&self, job: Job<'_>) -> Result<Vec<StagedFile>, ExecutorError> {
        let mut staged = Vec::new();
        for directory in &job.staging.directories {
            staged.push(folder_entry(directory.clone()));
        }
        let mut files: Vec<(String, PathBuf, bool)> = Vec::new();
        for input in &job.staging.inputs {
            if input.directory {
                staged.push(folder_entry(input.path.clone()));
                walk_folder(input, &mut files, &mut staged)?;
            } else {
                files.push((input.path.clone(), input.source.clone(), input.executable));
            }
        }
        if let Some(stdin) = &job.staging.stdin {
            let path = format!("{CONTROL_FOLDER}/{}", wrapper::STDIN);
            files.push((path, stdin.clone(), false));
        }
        let task = parse_name(&self.run, job.name).task;
        for (index, (path, source, executable)) in files.into_iter().enumerate() {
            let size = std::fs::metadata(&source)?.len();
            // The nodes still have what an earlier task of the run made, with its policies.
            let maker = task.and_then(|_| self.store.maker(&self.run, task, Path::new(&path)));
            let known = match_fetched(&source, maker, &self.fetched, MAX_UPLOAD_BYTES)
                .filter(|address| self.gathers || !storage::names_node(address));
            let address = match known {
                Some(address) => address,
                None => {
                    let address = format!("{STAGING_SCHEME}{}/{index}", job.name);
                    let upload = storage::upload_file(&self.rpc, &source, &address).await;
                    upload.map_err(|error| stage_error(&path, error))?.address
                }
            };
            staged.push(StagedFile {
                path,
                address: Some(address),
                directory: false,
                executable,
                size,
            });
        }
        Ok(staged)
    }

    /// The scratch folder of a finished attempt: the wrapper's control files and the outputs,
    /// read from the node, where uwe expects them.
    /// `prints` tells that the task keeps a long standard output as `STDOUT_FILE`.
    async fn collect(
        &self,
        name: &str,
        finished: TaskFinished,
        prints: bool,
    ) -> Result<Finished, ExecutorError> {
        let root = tempfile::Builder::new()
            .prefix(&format!("{}-", segment(name)))
            .tempdir_in(&self.scratch)?
            .keep();
        let control = root.join(CONTROL);
        std::fs::create_dir_all(&control)?;
        std::fs::create_dir_all(root.join(WORK))?;
        std::fs::write(control.join(wrapper::STDOUT), &finished.stdout_tail)?;
        std::fs::write(control.join(wrapper::STDERR), &finished.stderr_tail)?;
        if let Some(code) = finished.exit_code {
            std::fs::write(control.join(wrapper::EXIT), format!("{code}\n"))?;
        }
        // uwe reads the code of an accepted end from here, as the wrapper reports 0 for it.
        if let Some(code) = finished.accepted_code {
            std::fs::write(control.join(wrapper::USAGE), format!("exit_code {code}\n"))?;
        }
        if let (Some(started), Some(ended)) = (finished.started, finished.ended) {
            std::fs::write(control.join(wrapper::START), format!("{started}\n"))?;
            std::fs::write(control.join(wrapper::END), format!("{ended}\n"))?;
        }
        let mut files = Vec::new();
        if finished.exit_code == Some(0) {
            for output in &finished.outputs {
                self.fetch_output(&root, output).await?;
                if prints && output.path == STDOUT_FILE {
                    let whole = root.join(WORK).join(STDOUT_FILE);
                    std::fs::rename(whole, control.join(wrapper::STDOUT))?;
                    continue;
                }
                files.push(Collected {
                    path: output.path.clone(),
                    directory: output.directory,
                });
            }
        }
        let usage = finished.usage.map(|usage| Usage {
            cpu_usec: usage.cpu_usec,
            memory_peak: usage.memory_peak,
            read_bytes: usage.read_bytes,
            write_bytes: usage.write_bytes,
            ..Usage::default()
        });
        Ok(Finished {
            exit_code: finished.exit_code,
            files,
            root,
            usage,
            address: None,
            receipts: Vec::new(),
        })
    }

    async fn fetch_output(&self, root: &Path, output: &TaskOutput) -> Result<(), ExecutorError> {
        let invalid =
            |why: &str| ExecutorError::Unsupported(format!("output {}: {why}", output.path));
        let Some(local) = output_local_path(root, &output.path) else {
            return Err(invalid("the path leaves the task folder"));
        };
        if output.directory {
            if let Some(token) = output.files_token.as_deref() {
                std::fs::create_dir_all(&local)?;
                let mut page = 0u32;
                loop {
                    let request = HostRpcRequest::TaskDirectoryPage {
                        token: token.to_owned(),
                        page,
                    };
                    let (files, next_page) = match self.rpc.call(request).await {
                        Ok(HostRpcResult::TaskDirectoryPage { files, next_page }) => {
                            (files, next_page)
                        }
                        Ok(other) => {
                            return Err(engine_error(format!("unexpected answer {other:?}")));
                        }
                        Err(error) => return Err(engine_error(error.to_string())),
                    };
                    self.download_entries(&local, &output.path, &files).await?;
                    match next_page {
                        Some(next) if next > page => page = next,
                        Some(_) => {
                            return Err(engine_error(
                                "remote directory manifest page did not advance".into(),
                            ));
                        }
                        None => break,
                    }
                }
                return Ok(());
            }
            if !output.files.is_empty() || output.address.is_empty() {
                std::fs::create_dir_all(&local)?;
                self.download_entries(&local, &output.path, &output.files)
                    .await?;
                return Ok(());
            }
            return self.fetch_folder(&output.address, &local).await;
        }
        if let Some(parent) = local.parent() {
            std::fs::create_dir_all(parent)?;
        }
        let done = storage::download_hashed(&self.rpc, &output.address, &local)
            .await
            .map_err(|error| {
                engine_error(format!("cannot read output {}: {error}", output.path))
            })?;
        self.note_fetched(&done, &output.address, &local);
        Ok(())
    }

    async fn download_entries(
        &self,
        local: &Path,
        output_path: &str,
        files: &[DirectoryFile],
    ) -> Result<(), ExecutorError> {
        for entry in files {
            if entry.path.is_empty()
                || entry.path.contains('\0')
                || entry.path.starts_with('/')
                || !entry.path.split('/').all(single_segment)
            {
                return Err(ExecutorError::Unsupported(format!(
                    "output {output_path}: a directory file leaves the task folder"
                )));
            }
            let child = local.join(&entry.path);
            if let Some(parent) = child.parent() {
                std::fs::create_dir_all(parent)?;
            }
            let done = storage::download_hashed(&self.rpc, &entry.address, &child)
                .await
                .map_err(|error| {
                    engine_error(format!("cannot read output {}: {error}", entry.path))
                })?;
            self.note_fetched(&done, &entry.address, &child);
        }
        Ok(())
    }

    /// Reads a folder of the node file by file, through its listings.
    async fn fetch_folder(&self, address: &str, local: &Path) -> Result<(), ExecutorError> {
        let mut pending = vec![(address.to_owned(), local.to_owned())];
        while let Some((folder, target)) = pending.pop() {
            std::fs::create_dir_all(&target)?;
            let request = HostRpcRequest::StorageList {
                address: folder_list_address(&folder),
            };
            let entries = match self.rpc.call(request).await {
                Ok(HostRpcResult::StorageList { entries }) => entries,
                Ok(other) => return Err(engine_error(format!("unexpected answer {other:?}"))),
                Err(error) => return Err(engine_error(error.to_string())),
            };
            for entry in entries {
                let name = entry.name.trim_end_matches('/');
                if name.contains('\0') || name.contains('/') || !single_segment(name) {
                    return Err(engine_error(format!("the listing names {name:?}")));
                }
                let (child, path) = (child_address(&folder, name), target.join(name));
                if entry.directory {
                    pending.push((child, path));
                } else {
                    let done = storage::download_hashed(&self.rpc, &child, &path)
                        .await
                        .map_err(|error| engine_error(error.to_string()))?;
                    self.note_fetched(&done, &child, &path);
                }
            }
        }
        Ok(())
    }
}

impl DynBackend for CoordinatorBackend {
    fn pin<'a>(&'a self, image: &'a str) -> BoxFuture<'a, Result<Option<String>, ExecutorError>> {
        self.pin_at(image, None)
    }

    fn pin_at<'a>(
        &'a self,
        image: &'a str,
        site: Option<&'a str>,
    ) -> BoxFuture<'a, Result<Option<String>, ExecutorError>> {
        Box::pin(async move {
            let request = HostRpcRequest::PinImage {
                image: image.to_owned(),
                site: site.map(str::to_owned),
            };
            match self.rpc.call(request).await {
                Ok(HostRpcResult::PinImage { pinned }) => Ok(pinned),
                Ok(other) => Err(engine_error(format!("unexpected answer {other:?}"))),
                Err(ContractError::NotFound { message }) => Err(ExecutorError::MissingImage {
                    image: image.to_owned(),
                    reason: message,
                }),
                Err(error) => Err(engine_error(error.to_string())),
            }
        })
    }

    fn run<'a>(
        &'a self,
        job: Job<'a>,
        cancel: &'a CancellationToken,
    ) -> BoxFuture<'a, Result<Finished, ExecutorError>> {
        Box::pin(self.run_attempt(job, cancel))
    }

    fn hold(&self) {}

    fn release(&self) -> BoxFuture<'_, ()> {
        Box::pin(async {})
    }

    fn direct_sources(&self) -> bool {
        true
    }

    /// The node reads `aruna://` and `s3://` inputs itself; other inputs pass this machine.
    fn supports_direct(&self, reference: &::storage::DirectRef) -> bool {
        served(&reference.url) && reference.headers.is_empty()
    }

    fn orphans<'a>(&'a self, _run: &'a str) -> BoxFuture<'a, OrphansResult> {
        Box::pin(async { Ok(Vec::new()) })
    }

    /// Asks the node to stop the child jobs of the run; it reports them in its own records.
    fn stop_orphans<'a>(&'a self, run: &'a str) -> BoxFuture<'a, OrphansResult> {
        Box::pin(async move {
            let request = HostRpcRequest::StopOrphans {
                run_id: run.to_owned(),
            };
            match self.rpc.call(request).await {
                Ok(HostRpcResult::StopOrphans { .. }) => Ok(Vec::new()),
                Ok(other) => Err(engine_error(format!("unexpected answer {other:?}"))),
                Err(error) => Err(engine_error(error.to_string())),
            }
        })
    }
}

/// Builds the canonical task key seed, replacing per-run secret placeholders with stable markers.
fn task_key_seed(
    spec: &task_model::TaskSpec,
    clean: &task_model::TaskSpec,
    secrets: &[SecretPlaceholder],
) -> Result<String, ExecutorError> {
    let canonical = match secrets.is_empty() {
        true => spec.canonical(),
        false => {
            let mut keyed = clean.clone();
            for secret in secrets {
                let env_name = secret.env_name.as_deref().unwrap_or(&secret.name);
                // No variable holds a NUL, so no task without the secret has this key.
                let marker = format!("\0secret:{}", secret.name);
                keyed
                    .environment
                    .insert(env_name.to_owned(), EnvironmentValue::Literal(marker));
            }
            keyed.canonical()
        }
    }
    .map_err(|error| ExecutorError::Unsupported(error.to_string()))?;
    String::from_utf8(canonical)
        .map_err(|_| ExecutorError::Unsupported("the task specification is no text".into()))
}

/// Takes the names of the secrets that a Nextflow process asks for out of the task environment.
fn named_secrets(
    secrets: &[SecretPlaceholder],
    clean: &mut task_model::TaskSpec,
) -> Result<Vec<SecretPlaceholder>, ExecutorError> {
    let names = match clean.environment.get(SECRET_NAMES) {
        Some(EnvironmentValue::Literal(text)) => serde_json::from_str::<Vec<String>>(text).ok(),
        _ => None,
    };
    // Any other text is a variable that a workflow sets for itself.
    let Some(names) = names else {
        return Ok(Vec::new());
    };
    clean.environment.remove(SECRET_NAMES);
    let known = |name: String| {
        // The wrapper would set a variable of the same name again, over the secret.
        clean.environment.remove(&name);
        let secret = secrets.iter().find(|secret| secret.name == name);
        secret.cloned().ok_or_else(|| {
            ExecutorError::Unsupported(format!(
                "the task asks for the secret {name}, which the run was not given; choose one for \
                 it when you start the run"
            ))
        })
    };
    names.into_iter().map(known).collect()
}

/// Moves secret placeholders out of the task environment so the wrapper never overwrites
/// container `vault_env`, and refuses placeholders pasted into commands or partial strings.
fn extract_secrets(
    secrets: &[SecretPlaceholder],
    spec: &task_model::TaskSpec,
) -> Result<(task_model::TaskSpec, Vec<SecretPlaceholder>), ExecutorError> {
    let mut clean = spec.clone();
    let mut found = named_secrets(secrets, &mut clean)?;
    if secrets.is_empty() {
        return Ok((clean, found));
    }
    for argument in &spec.arguments {
        if let Some(secret) = (secrets.iter()).find(|secret| argument.contains(&secret.placeholder))
        {
            return Err(ExecutorError::Unsupported(format!(
                "secret {} must be passed through the task environment, not command arguments",
                secret.name
            )));
        }
    }
    for (env_name, value) in &spec.environment {
        let EnvironmentValue::Literal(text) = value else {
            continue;
        };
        let Some(secret) = (secrets.iter()).find(|secret| text.contains(&secret.placeholder))
        else {
            continue;
        };
        if text != &secret.placeholder {
            return Err(ExecutorError::Unsupported(format!(
                "secret {} must be the full value of an environment variable",
                secret.name
            )));
        }
        clean.environment.remove(env_name);
        found.push(SecretPlaceholder {
            name: secret.name.clone(),
            placeholder: secret.placeholder.clone(),
            env_name: (env_name != &secret.name).then(|| env_name.clone()),
        });
    }
    Ok((clean, found))
}

/// Puts a copy in the place of each linked output file or folder, as a node takes no links.
/// Folder links that leave the work folder or lead back above themselves stay, with a message.
/// The task fails when a copy cannot be made, else its result would lack files unseen.
const FOLLOW: &str = r#"work_real=$(CDPATH= cd -- "$work" 2> /dev/null && pwd -P)
# Whether the folder $1 that $2 links to may be copied below $into: it lies in the work folder and
# holds neither $into nor itself, as the chain $3 of copied folders shows.
may_copy() {
    case $1/ in
        "$work_real"/*) ;;
        *)
            echo "skipping linked output $2: target leaves the task folder" >&2
            return 1
            ;;
    esac
    case $into/ in
        "$1"/*) ;;
        *) case $3 in *"|$1|"*) ;; *) return 0 ;; esac ;;
    esac
    echo "skipping linked output $2: link forms a cycle" >&2
    return 1
}
copy_tree() {
    local src="$1" dst="$2" seen="$3" label="$4" entry name target real
    # A folder that cannot be listed would look empty.
    [ -r "$src" ] || return 1
    if [ -n "${BASH_VERSION:-}" ]; then
        set -- "$src"/*
    else
        set -- "$src"/* "$src"/.[!.]* "$src"/..?*
    fi
    for entry do
        [ -e "$entry" ] || [ -L "$entry" ] || continue
        name=${entry##*/}
        target=$dst/$name
        if [ -d "$entry" ]; then
            real=$(CDPATH= cd -- "$entry" 2> /dev/null && pwd -P) || return 1
            [ ! -L "$entry" ] || may_copy "$real" "$label/$name" "$seen" || continue
            mkdir -- "$target" || return 1
            copy_tree "$entry" "$target" "$seen$real|" "$label/$name" || return 1
        elif [ -f "$entry" ]; then
            cp -L -- "$entry" "$target" || return 1
        fi
    done
    return 0
}
follow_dir() {
    local path="$1" real copy
    case $path in */*) into=${path%/*} ;; *) into=. ;; esac
    if into=$(CDPATH= cd -- "$into" 2> /dev/null && pwd -P) \
        && real=$(CDPATH= cd -- "$path" 2> /dev/null && pwd -P); then
        may_copy "$real" "$path" "" || return 0
        copy=$path.uwe
        while [ -e "$copy" ] || [ -L "$copy" ]; do copy=$copy~; done
        mkdir -- "$copy" && copy_tree "$path" "$copy" "|$real|" "$path" \
            && rm -f -- "$path" && mv -- "$copy" "$path" && return 0
        rm -rf -- "$copy"
    fi
    echo "no copy of the linked output $path could take its place" >&2
    lost=1
}
follow() {
    local path="$1" entry copy
    if [ -d "$path" ] && [ ! -L "$path" ]; then
        if [ -n "${BASH_VERSION:-}" ]; then
            set -- "$path"/*
        else
            set -- "$path"/* "$path"/.[!.]* "$path"/..?*
        fi
        for entry do
            [ -e "$entry" ] || [ -L "$entry" ] || continue
            follow "$entry"
        done
        return 0
    fi
    if [ -L "$path" ] && [ -d "$path" ]; then
        follow_dir "$path"
        return 0
    fi
    [ -L "$path" ] && [ -f "$path" ] || return 0
    copy=$path.uwe
    while [ -e "$copy" ] || [ -L "$copy" ]; do copy=$copy~; done
    cp -L -- "$path" "$copy" && mv -f -- "$copy" "$path" && return 0
    rm -f -- "$copy"
    echo "no copy of the linked output $path could take its place" >&2
    lost=1
}
# Puts copies in the place of linked folders above $1. Fails when one stays, as its content is
# not the task's to change.
follow_above() {
    local rest="$1" path=
    case /$rest/ in */../*) return 1 ;; esac
    while :; do
        case $rest in */*) ;; *) return 0 ;; esac
        path=$path${rest%%/*}
        rest=${rest#*/}
        if [ -L "$path" ]; then
            [ ! -d "$path" ] || follow_dir "$path"
            [ ! -L "$path" ] || return 1
        fi
        path=$path/
    done
}
lost=
while IFS= read -r line; do
    line=${line#* }
    case $line in /*) continue ;; esac
    if follow_above "$line"; then follow "$line"; fi
done < "$control/manifest" 2>> "$control/stderr" || lost=1
[ -z "$lost" ] || echo 1 > "$control/exit" || exit 1
"#;

/// Keeps a standard output of `TAIL_BYTES` or more as `STDOUT_FILE`, as the node answers only its
/// end. One byte more than the 16 MiB that uwe takes lets uwe refuse the rest with its reason.
const KEEP_STDOUT: &str = r#"if [ "$status" -eq 0 ] && [ -s "$control/stdout" ]; then
    size=$(wc -c < "$control/stdout") || size=65536
    if [ "$size" -ge 65536 ]; then
        rm -rf -- "$work/.aruna-stdout"
        head -c 16777217 "$control/stdout" > "$work/.aruna-stdout" \
            && echo "file .aruna-stdout" >> "$control/manifest" || {
            echo "the standard output of the task could not be kept" >&2
            echo 1 > "$control/exit" || exit 1
        }
    fi
fi 2>> "$control/stderr"
"#;

/// The script that runs a task and collects its outputs, with what it `prints` if asked.
fn task_script(spec: &task_model::TaskSpec, folders: &Folders<'_>, prints: bool) -> String {
    let end = format!("echo '{}'\n", wrapper::ENDED);
    let keep = if prints { KEEP_STDOUT } else { "" };
    wrapper::wrapper(spec, folders).replacen(&end, &format!("{FOLLOW}{keep}{end}"), 1)
}

/// Lets the step's settings decide size, site and network where they say anything.
fn apply_settings(
    settings: &ArunaStepSettings,
    resources: &mut TaskResources,
    site: &mut Option<String>,
    network: &mut bool,
) {
    let given = &settings.resources;
    if let Some(cpus) = given.cpus {
        resources.cpus = (cpus.ceil() as u32).max(1);
    }
    resources.memory_bytes = settings.memory_bytes().or(resources.memory_bytes);
    resources.disk_bytes = settings.disk_bytes().or(resources.disk_bytes);
    resources.time_seconds = settings.walltime_seconds().or(resources.time_seconds);
    resources.gpus = given.gpus.unwrap_or(resources.gpus);
    if let Some(named) = &settings.placement.site {
        *site = Some(named.clone());
    }
    if let Some(allowed) = settings.execution.network {
        *network = allowed;
    }
}

fn folder_entry(path: String) -> StagedFile {
    StagedFile {
        path,
        address: None,
        directory: true,
        executable: false,
        size: 0,
    }
}

/// The files and folders below a local folder input, each at its path in the task.
fn walk_folder(
    input: &Staged,
    files: &mut Vec<(String, PathBuf, bool)>,
    staged: &mut Vec<StagedFile>,
) -> Result<(), ExecutorError> {
    let mut pending = vec![(input.source.clone(), input.path.clone())];
    while let Some((folder, path)) = pending.pop() {
        for entry in std::fs::read_dir(&folder)? {
            let entry = entry?;
            let name = entry.file_name().to_string_lossy().into_owned();
            let child = format!("{path}/{name}");
            let kind = entry.file_type()?;
            if kind.is_dir() {
                staged.push(folder_entry(child.clone()));
                pending.push((entry.path(), child));
            } else if kind.is_file() {
                files.push((child, entry.path(), input.executable));
            } else {
                return Err(ExecutorError::Unsupported(format!(
                    "the input {child} is neither a file nor a folder"
                )));
            }
        }
    }
    Ok(())
}

/// Splits `<run>-<identity>-<attempt>`; the identity is `<step>-<task>` where uwe numbers it.
fn parse_name(run: &str, name: &str) -> AttemptName {
    let rest = name
        .strip_prefix(run)
        .and_then(|rest| rest.strip_prefix('-'))
        .unwrap_or(name);
    let (identity, attempt) = match rest.rsplit_once('-') {
        Some((identity, attempt)) => match attempt.parse() {
            Ok(attempt) => (identity, attempt),
            Err(_) => (rest, 1),
        },
        None => (rest, 1),
    };
    let (step, task) = match identity.rsplit_once('-') {
        Some((step, task)) => match task.parse() {
            Ok(task) => (step, Some(task)),
            Err(_) => (identity, None),
        },
        None => (identity, None),
    };
    AttemptName {
        step: step.to_owned(),
        task,
        attempt,
    }
}

/// A name as one path segment, as uwe names attempts after task identities.
fn segment(text: &str) -> String {
    text.chars()
        .map(
            |letter| match letter.is_ascii_alphanumeric() || "._-".contains(letter) {
                true => letter,
                false => '_',
            },
        )
        .collect()
}

/// Places the trailing folder slash before any `?query` suffix when listing a folder.
fn folder_list_address(folder: &str) -> String {
    match folder.split_once('?') {
        Some((base, query)) => format!("{}/?{query}", base.trim_end_matches('/')),
        None => format!("{}/", folder.trim_end_matches('/')),
    }
}

/// Returns an immutable version-pinned address for `address`, or `None` if no version is known.
fn pinned_address(address: &str, version: Option<&str>) -> Option<String> {
    if storage::has_version(address) {
        return Some(address.to_owned());
    }
    let ver = version?;
    let pinned = storage::pin_version(address, ver);
    storage::has_version(&pinned).then_some(pinned)
}

/// Joins one listed child name onto a folder address, percent-encoding special key characters
/// while leaving any query suffix intact.
fn child_address(folder: &str, name: &str) -> String {
    let encoded = aruna_workflow_contract::host::encode_key(name);
    match folder.split_once('?') {
        Some((base, query)) => format!("{}/{encoded}?{query}", base.trim_end_matches('/')),
        None => format!("{}/{encoded}", folder.trim_end_matches('/')),
    }
}

fn engine_error(message: String) -> ExecutorError {
    ExecutorError::Engine {
        engine: "aruna".into(),
        message,
    }
}

/// A staging refusal that another attempt would not change fails the task; a host fault is retried.
fn stage_error(path: &str, error: ContractError) -> ExecutorError {
    let message = format!("cannot stage {path}: {error}");
    match error {
        ContractError::Cancelled { .. } => ExecutorError::Cancelled,
        ContractError::Invalid { .. } | ContractError::Internal { .. } => engine_error(message),
        ContractError::Version { .. }
        | ContractError::Workflow { .. }
        | ContractError::Unsupported { .. }
        | ContractError::NotFound { .. }
        | ContractError::Denied { .. } => ExecutorError::Unsupported(message),
    }
}

/// Whether `part` is a single normal path component on this OS (allows POSIX literal `\`).
fn single_segment(part: &str) -> bool {
    let mut comps = Path::new(part).components();
    matches!(comps.next(), Some(Component::Normal(_))) && comps.next().is_none()
}

/// Resolves a manifest output path strictly inside `root`, normalizing repeated leading slashes.
fn output_local_path(root: &Path, path: &str) -> Option<PathBuf> {
    if path.is_empty() || path.contains('\0') {
        return None;
    }
    if path.starts_with('/') {
        let mut parts = Vec::new();
        for part in path.trim_start_matches('/').split('/') {
            match part {
                "" | "." => continue,
                normal if single_segment(normal) => parts.push(normal),
                _ => return None,
            }
        }
        if parts.is_empty() {
            return None;
        }
        let mut local = root.join(CONTROL).join(wrapper::ROOT);
        for part in parts {
            local.push(part);
        }
        return Some(local);
    }
    let mut local = root.join(WORK);
    for part in path.split('/') {
        match part {
            "" | "." => continue,
            normal if single_segment(normal) => local.push(normal),
            _ => return None,
        }
    }
    Some(local)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_attempt_names() {
        let parsed = parse_name("run-1", "run-1-sayHello-12-2");
        let expected = AttemptName {
            step: "sayHello".into(),
            task: Some(12),
            attempt: 2,
        };
        assert_eq!(parsed, expected);
        let unnumbered = parse_name("run-1", "run-1-greet-1");
        assert_eq!((unnumbered.step.as_str(), unnumbered.task), ("greet", None));
        assert_eq!(parse_name("other", "x").step, "x");
    }

    #[test]
    fn settings_override_size() {
        let settings = ArunaStepSettings::from_value(serde_json::json!({
            "resources": {"cpus": 1.5, "memory_gib": 2, "gpus": 1, "walltime_minutes": 3},
            "placement": {"site": "giessen"},
            "execution": {"network": false},
        }))
        .expect("reads");
        let mut resources = TaskResources {
            cpus: 1,
            disk_bytes: Some(7),
            ..TaskResources::default()
        };
        let (mut site, mut network) = (None, true);
        apply_settings(&settings, &mut resources, &mut site, &mut network);
        assert_eq!(resources.cpus, 2);
        assert_eq!(resources.memory_bytes, Some(2 << 30));
        assert_eq!(resources.disk_bytes, Some(7));
        assert_eq!((resources.gpus, resources.time_seconds), (1, Some(180)));
        assert_eq!((site.as_deref(), network), (Some("giessen"), false));
        let open = ArunaStepSettings::from_value(serde_json::json!({
            "execution": {"network": true},
        }))
        .expect("reads");
        let mut isolated = false;
        apply_settings(&open, &mut resources, &mut site, &mut isolated);
        assert!(isolated);
    }

    fn plain_spec() -> task_model::TaskSpec {
        task_model::TaskSpec {
            format: 1,
            namespace: String::new(),
            image: None,
            arguments: vec!["echo".into(), "ok".into()],
            workdir: None,
            environment: Default::default(),
            inputs: Vec::new(),
            outputs: Vec::new(),
            output_manifest: None,
            stdin: None,
            containers: Vec::new(),
            replaces_entrypoint: false,
            run_as: None,
            success_codes: Default::default(),
        }
    }

    #[test]
    fn extracts_secret_env() {
        let secret = SecretPlaceholder {
            name: "TOKEN".into(),
            placeholder: "__ARUNA_SECRET_abc_TOKEN__".into(),
            env_name: None,
        };
        let secrets = [secret.clone()];
        let mut spec = plain_spec();
        spec.environment.insert(
            "TOKEN".into(),
            EnvironmentValue::Literal(secret.placeholder.clone()),
        );
        spec.environment.insert(
            "ALT".into(),
            EnvironmentValue::Literal(secret.placeholder.clone()),
        );
        spec.environment
            .insert("PLAIN".into(), EnvironmentValue::Literal("hello".into()));
        let (clean, extracted) = extract_secrets(&secrets, &spec).expect("extracts");
        assert!(!clean.environment.contains_key("TOKEN"));
        assert!(!clean.environment.contains_key("ALT"));
        assert_eq!(
            clean.environment.get("PLAIN"),
            Some(&EnvironmentValue::Literal("hello".into()))
        );
        assert_eq!(extracted.len(), 2);
        assert!(
            extracted
                .iter()
                .any(|item| item.name == "TOKEN" && item.env_name.is_none())
        );
        assert!(
            extracted
                .iter()
                .any(|item| item.name == "TOKEN" && item.env_name.as_deref() == Some("ALT"))
        );

        let mut in_args = spec.clone();
        in_args.arguments.push(secret.placeholder.clone());
        assert!(extract_secrets(&secrets, &in_args).is_err());

        let mut partial = spec;
        partial.environment.insert(
            "HDR".into(),
            EnvironmentValue::Literal(format!("Bearer {}", secret.placeholder)),
        );
        assert!(extract_secrets(&secrets, &partial).is_err());
    }

    #[test]
    fn keys_secret_tasks() {
        let mut plain = plain_spec();
        plain.format = task_model::FORMAT;
        let plain_bytes = plain.canonical().expect("canonical");
        let (clean, extracted) = extract_secrets(&[], &plain).expect("extracts");
        let seed = task_key_seed(&plain, &clean, &extracted).expect("seed");
        assert_eq!(seed.as_bytes(), plain_bytes.as_slice());

        let with_secret = |name: &str, placeholder: &str, env_name: &str| {
            let secret = SecretPlaceholder {
                name: name.into(),
                placeholder: placeholder.into(),
                env_name: None,
            };
            let mut spec = plain.clone();
            spec.environment.insert(
                env_name.into(),
                EnvironmentValue::Literal(placeholder.into()),
            );
            let (clean, extracted) = extract_secrets(&[secret], &spec).expect("extracts");
            task_key_seed(&spec, &clean, &extracted).expect("seed")
        };
        let first = with_secret("TOKEN", "__ARUNA_SECRET_aaa_TOKEN__", "TOKEN");
        let second = with_secret("TOKEN", "__ARUNA_SECRET_bbb_TOKEN__", "TOKEN");
        let other_name = with_secret("OTHER", "__ARUNA_SECRET_ccc_OTHER__", "TOKEN");
        let other_env = with_secret("TOKEN", "__ARUNA_SECRET_ddd_TOKEN__", "ALT");
        assert_eq!(first, second);
        assert_ne!(first, other_name);
        assert_ne!(first, other_env);
        assert!(!first.contains("aaa"));
    }

    // A node takes no links, so an output that is one, or lies in an output folder as one, is a
    // file of its own once the task ended; other links stay.
    #[test]
    fn follows_output_links() {
        let root = run_script(LINKING, &["a b.bam", "-d.bam", "out", "none*"]);
        let file = |name: &str| {
            let path = root.path().join("work").join(name);
            let kind = std::fs::symlink_metadata(&path)
                .expect("a file")
                .file_type();
            (
                kind.is_file(),
                std::fs::read_to_string(&path).expect("text"),
            )
        };
        for name in ["a b.bam", "-d.bam", "out/deep/.y.bam", "inputs/x.bam"] {
            assert_eq!(file(name), (true, "reads".into()), "{name}");
        }
        assert_eq!(file("a b.bam.uwe"), (true, "mine".into()));
        assert!(!file("kept.bam").0, "no output, so it stays a link");
        let manifest = std::fs::read_to_string(root.path().join("control/manifest"));
        assert_eq!(
            manifest.expect("a manifest"),
            "file a b.bam\nfile -d.bam\ndirectory out\n"
        );
        let control = |name: &str| std::fs::read_to_string(root.path().join("control").join(name));
        assert_eq!(control("exit").expect("a code"), "0\n");
        assert_eq!(control("stderr").expect("a text"), "");
    }

    // Only the list that uwe writes names secrets.
    #[test]
    fn keeps_own_variable() {
        let mut spec = plain_spec();
        let own = EnvironmentValue::Literal("ordinary".into());
        spec.environment.insert(SECRET_NAMES.into(), own.clone());
        let (clean, found) = extract_secrets(&[], &spec).expect("an ordinary variable");
        assert!(found.is_empty());
        assert_eq!(clean.environment.get(SECRET_NAMES), Some(&own));
    }

    // The node knows the line by which the log of a container ends.
    #[test]
    fn names_wrapper_line() {
        assert_eq!(aruna_workflow_contract::host::WRAPPER_ENDED, wrapper::ENDED);
    }

    // The node answers only the end of what a task prints, so a long text also becomes a file, up
    // to a size that uwe refuses with its reason.
    #[test]
    fn keeps_long_stdout() {
        const LIMIT: usize = 16 << 20;
        for (printed, kept) in [
            (65_535, None),
            (65_536, Some(65_536)),
            (LIMIT + 5, Some(LIMIT + 1)),
        ] {
            let tool = format!("ln -s inputs/x.bam .aruna-stdout; head -c {printed} /dev/zero");
            let root = run_script(&tool, &["none*"]);
            let read = |name: &str| std::fs::read_to_string(root.path().join("control").join(name));
            assert_eq!(read("exit").expect("a code"), "0\n");
            let listed = kept.map_or("", |_| "file .aruna-stdout\n");
            assert_eq!(read("manifest").expect("a manifest"), listed, "{printed}");
            let file = std::fs::read(root.path().join("work/.aruna-stdout")).expect("a file");
            assert_eq!(file.len(), kept.unwrap_or("reads".len()), "{printed}");
            let input = std::fs::read(root.path().join("work/inputs/x.bam")).expect("a file");
            assert_eq!(input, b"reads");
        }
    }

    const LINKING: &str = "ln -s inputs/x.bam 'a b.bam' && ln -s inputs/x.bam kept.bam && \
                           ln -s inputs/x.bam ./-d.bam && printf mine > 'a b.bam.uwe' && \
                           mkdir -p out/deep && ln -s ../../inputs/x.bam out/deep/.y.bam";

    // A linked output folder, or one inside an output folder, becomes a real folder with its files,
    // including names with spaces, a leading hyphen and leading double dots.
    #[test]
    fn follows_folder_links() {
        let tool = "mkdir -p 'real dir/sub dir' 'real dir/.hidden' 'real dir/-dash' 'real dir/..dots' && \
                    printf data > 'real dir/sub dir/a b.txt' && \
                    printf dot > 'real dir/.hidden/b.txt' && \
                    printf dash > 'real dir/-dash/-file.txt' && \
                    printf dots > 'real dir/..dots/..a' && \
                    ln -s ../../inputs/x.bam 'real dir/sub dir/in file.bam' && \
                    ln -s 'real dir' 'out dir' && ln -s 'real dir' ./-out && \
                    ln -s 'real dir' ..out && mkdir -p out && \
                    ln -s '../real dir' 'out/linked dir' && \
                    ln -s '../real dir' out/-linked && ln -s '../real dir' out/..linked";
        let root = run_script(tool, &["out dir", "-out", "..out", "out"]);
        for dir in [
            "out dir",
            "-out",
            "..out",
            "out/linked dir",
            "out/-linked",
            "out/..linked",
        ] {
            let path = root.path().join("work").join(dir);
            let meta = std::fs::symlink_metadata(&path).expect("folder exists");
            assert!(
                meta.file_type().is_dir(),
                "{dir} should be a real directory"
            );
            for (rel, want) in [
                ("sub dir/a b.txt", "data"),
                (".hidden/b.txt", "dot"),
                ("-dash/-file.txt", "dash"),
                ("..dots/..a", "dots"),
                ("sub dir/in file.bam", "reads"),
            ] {
                let file = path.join(rel);
                assert!(
                    std::fs::symlink_metadata(&file)
                        .expect(rel)
                        .file_type()
                        .is_file(),
                    "{dir}/{rel} should be a real file"
                );
                assert_eq!(std::fs::read_to_string(&file).unwrap(), want);
            }
        }
        let control = |name: &str| std::fs::read_to_string(root.path().join("control").join(name));
        assert_eq!(control("exit").expect("a code"), "0\n");
        assert_eq!(control("stderr").expect("a text"), "");
    }

    // Folder links leaving the task work directory or forming cycles are left out with a message.
    #[test]
    fn skips_unsafe_links() {
        let outside = tempfile::tempdir().expect("outside dir");
        std::fs::write(outside.path().join("secret.txt"), "nope").expect("writes");
        let tool = format!(
            "mkdir -p out/a && printf ok > out/ok.txt && \
             ln -s '{}' out/escape && ln -s .. out/a/back && ln -s . out/self",
            outside.path().display()
        );
        let root = run_script(&tool, &["out"]);
        let work = root.path().join("work");
        assert!(
            std::fs::symlink_metadata(work.join("out/escape"))
                .unwrap()
                .file_type()
                .is_symlink()
        );
        assert!(
            std::fs::symlink_metadata(work.join("out/a/back"))
                .unwrap()
                .file_type()
                .is_symlink()
        );
        assert!(
            std::fs::symlink_metadata(work.join("out/self"))
                .unwrap()
                .file_type()
                .is_symlink()
        );
        assert_eq!(
            std::fs::read_to_string(work.join("out/ok.txt")).unwrap(),
            "ok"
        );
        let control = |name: &str| std::fs::read_to_string(root.path().join("control").join(name));
        assert_eq!(control("exit").expect("a code"), "0\n");
        let stderr = control("stderr").expect("stderr");
        assert!(stderr.contains("leaves the task folder"), "{stderr}");
        assert!(stderr.contains("forms a cycle"), "{stderr}");
    }

    // An output below a linked folder is delivered too. A link that leads back to a folder above
    // itself or out of the work folder stays, and nothing outside the work folder is changed.
    #[test]
    fn follows_links_above() {
        let outside = tempfile::tempdir().expect("outside dir");
        std::fs::write(outside.path().join("own.txt"), "own").expect("writes");
        let beyond = outside.path().join("link.txt");
        std::os::unix::fs::symlink("own.txt", &beyond).expect("links");
        let tool = format!(
            "mkdir real loop pair && printf a > real/x.txt && printf b > loop/y.txt && \
             ln -s real out && ln -s . loop/self && ln -s ../real pair/one && \
             ln -s ../pair real/back && ln -s '{}' ext",
            outside.path().display()
        );
        let root = run_script(
            &tool,
            &["out/*.txt", "loop/self", "pair/one", "ext/link.txt"],
        );
        let work = root.path().join("work");
        let linked = |path: &std::path::Path| {
            let meta = std::fs::symlink_metadata(path).expect("still there");
            meta.file_type().is_symlink()
        };
        assert!(!linked(&work.join("out")) && !linked(&work.join("pair/one")));
        for file in ["out/x.txt", "pair/one/x.txt"] {
            assert_eq!(std::fs::read_to_string(work.join(file)).expect(file), "a");
        }
        assert!(linked(&work.join("loop/self")) && linked(&work.join("ext")) && linked(&beyond));
        assert_eq!(
            std::fs::read_dir(work.join("loop")).expect("lists").count(),
            2
        );
        assert_eq!(std::fs::read_dir(outside.path()).expect("lists").count(), 2);
        let control = |name: &str| std::fs::read_to_string(root.path().join("control").join(name));
        assert_eq!(control("exit").expect("a code"), "0\n");
        let stderr = control("stderr").expect("stderr");
        assert!(stderr.contains("loop/self: link forms a cycle"), "{stderr}");
        assert!(
            stderr.contains("ext: target leaves the task folder"),
            "{stderr}"
        );
    }

    // The wrapper took a copy of an output outside the work folder, where nobody may write.
    #[test]
    fn leaves_absolute_links() {
        let root = run_script("echo made > z.txt", &["/proc/self/exe", "z.txt"]);
        let control = |name: &str| std::fs::read_to_string(root.path().join("control").join(name));
        assert_eq!(control("stderr").expect("a text"), "");
        assert_eq!(control("exit").expect("a code"), "0\n");
        assert!(root.path().join("control/root/proc/self/exe").is_file());
    }

    // The node skips a link, so a copy that fails, as on a full disk, must fail the task. No user
    // can read this target, also not root.
    #[test]
    fn lost_copies_fail() {
        let tool = "mkdir -p out/deep && ln -s /proc/self/mem out/deep/y.bam && echo made > z.txt";
        let root = run_script(tool, &["out", "z.txt"]);
        let control = |name: &str| std::fs::read_to_string(root.path().join("control").join(name));
        assert_eq!(control("exit").expect("a code"), "1\n");
        let errors = control("stderr").expect("a text");
        assert!(
            errors.contains("no copy of the linked output out/deep/y.bam"),
            "{errors}"
        );
        assert!(!root.path().join("work/out/deep/y.bam.uwe").exists());
    }

    /// Runs a task script with `tool` as its program in a new folder, which it returns.
    fn run_script(tool: &str, outputs: &[&str]) -> tempfile::TempDir {
        let root = tempfile::tempdir().expect("a folder");
        let at = |name: &str| root.path().join(name).to_string_lossy().into_owned();
        let (work, control, home) = (at("work"), at("control"), at("home"));
        std::fs::create_dir_all(root.path().join("work/inputs")).expect("makes a folder");
        std::fs::write(root.path().join("work/inputs/x.bam"), "reads").expect("writes");
        let mut spec = plain_spec();
        spec.format = task_model::FORMAT;
        spec.arguments = ["sh", "-c", tool].map(String::from).to_vec();
        spec.outputs = (outputs.iter())
            .map(|pattern| task_model::OutputRule {
                pattern: pattern.to_string(),
            })
            .collect();
        let folders = Folders {
            work: &work,
            control: &control,
            home: &home,
            outbox: "",
            owner: "",
        };
        let script = root.path().join("task.sh");
        std::fs::write(&script, task_script(&spec, &folders, true)).expect("writes the script");
        let ended = std::process::Command::new("sh").arg(&script).output();
        let ended = ended.expect("sh runs");
        let errors = String::from_utf8_lossy(&ended.stderr).into_owned();
        assert!(ended.status.success() && errors.is_empty(), "{errors}");
        root
    }

    #[test]
    fn encodes_child_address() {
        assert_eq!(
            folder_list_address("aruna://results/dir?node=peer"),
            "aruna://results/dir/?node=peer"
        );
        assert_eq!(
            child_address("aruna://results/dir", "score%20.csv"),
            "aruna://results/dir/score%2520.csv"
        );
        assert_eq!(
            child_address("aruna://results/dir/?node=peer", "what?#1.csv"),
            "aruna://results/dir/what%3F%231.csv?node=peer"
        );
        let root = Path::new("/scratch/task");
        assert_eq!(
            output_local_path(root, "//tmp/result"),
            Some(root.join(CONTROL).join(wrapper::ROOT).join("tmp/result"))
        );
        assert_eq!(output_local_path(root, "."), Some(root.join(WORK)));
        assert_eq!(
            output_local_path(root, "a\\b.txt"),
            Some(root.join(WORK).join("a\\b.txt"))
        );
        assert_eq!(output_local_path(root, "/"), None);
        assert_eq!(output_local_path(root, "../escape"), None);
    }

    #[test]
    fn pins_fetched_addresses() {
        assert_eq!(
            pinned_address("aruna://results/dir/a.txt", Some("v1")).as_deref(),
            Some("aruna://results/dir/a.txt?version=v1")
        );
        assert_eq!(
            pinned_address("aruna://results/dir/a.txt?version=v0", Some("v1")).as_deref(),
            Some("aruna://results/dir/a.txt?version=v0")
        );
        assert_eq!(pinned_address("aruna://results/dir/a.txt", None), None);
        assert_eq!(pinned_address("aruna-staging://x/0", Some("v1")), None);
    }

    // A refusal the host would repeat fails the task; only a host fault is tried again.
    #[test]
    fn staging_refusal_final() {
        let refused = ContractError::Unsupported {
            message: "too large".into(),
        };
        let final_error = stage_error("a.bin", refused);
        assert!(matches!(final_error, ExecutorError::Unsupported(_)));
        let fault = stage_error("a.bin", ContractError::internal("down"));
        assert!(matches!(fault, ExecutorError::Engine { .. }));
        let stopped = ContractError::Cancelled {
            reason: "stop".into(),
        };
        assert!(matches!(
            stage_error("a.bin", stopped),
            ExecutorError::Cancelled
        ));
    }
}
