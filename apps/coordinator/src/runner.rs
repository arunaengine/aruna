//! Runs one workflow with uwe: tasks go to the node as calls, data through the host storage,
//! every run change to the node's run log, and uwe's events out as live events.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::{BTreeMap, HashMap, HashSet};
use std::io::{Read, Write};
use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use aruna_workflow_contract::host::SecretPlaceholder;
use aruna_workflow_contract::message::{
    LogStream, ProgressCounts, RunFinishedPayload, RunStartPayload, TaskChange, TaskState,
};
use aruna_workflow_contract::preflight::check_path;
use aruna_workflow_contract::{ContractError, HostRpcRequest, HostRpcResult, LiveWorkflowEvent};
use executor::MemoryJournal;
use run_database::RunReader;
use serde_json::{Map, Value, json};
use sha2::{Digest as _, Sha256};
use tokio::time::Instant;
use uwe::application::Policy;
use uwe::run::{
    Event, HostExecutor, HostStorage, Listener, NetworkRule, PrintSink, RunRequest, SecretValues,
};

use crate::backend::{CoordinatorBackend, FetchedFiles, STAGING_SCHEME};
use crate::changes::{Relocation, lineage_pages, logged_starts};
use crate::composed;
use crate::protocol::RpcClient;
use crate::run_store::CoordinatorRunStore;
use crate::source::Workspace;
use crate::storage::{self, CoordinatorStorage, served};

/// How long a run tries to deliver a result that the host cannot take.
const PATIENCE: Duration = Duration::from_secs(15 * 60);
const FIRST_PAUSE: Duration = Duration::from_secs(1);
const LONGEST_PAUSE: Duration = Duration::from_secs(30);

/// Runs the workflow of `payload` as run `run_id` and says how it ended. A run that cannot
/// start ends as failed with the reason, retryable when the host or the coordinator failed.
pub async fn run_workflow(
    rpc: RpcClient,
    run_id: String,
    payload: RunStartPayload,
    secrets_file: Option<&Path>,
) -> RunFinishedPayload {
    let cancel = rpc.cancel_token();
    let continued = logged_starts(&run_id, &payload.prior_log_pages).0 > 0;
    let ended = prepare_and_run(&rpc, run_id.clone(), payload, secrets_file).await;
    let stopped = cancel.is_cancelled();
    // A stopped run whose tasks the host could not all stop stays cancelling until a repeat.
    let mut stop_failed = false;
    if stopped || continued {
        let request = aruna_workflow_contract::HostRpcRequest::StopOrphans { run_id };
        if let Err(error) = rpc.call(request).await {
            tracing::warn!(%error, "the host did not stop the tasks of the run");
            stop_failed = stopped;
        }
    }
    match ended {
        Ok(ran) => RunFinishedPayload {
            success: ran.error.is_none() && !stopped,
            error: ran.error,
            retryable: stop_failed,
            stopped,
            final_summary_json: ran.summary,
        },
        Err(error) => RunFinishedPayload {
            success: false,
            retryable: match stopped {
                true => stop_failed,
                false => matches!(error, ContractError::Internal { .. }),
            },
            error: Some(error.to_string()),
            stopped,
            final_summary_json: json!({}),
        },
    }
}

/// How a run that started ended: the error of the run, if any, and its summary.
struct Ran {
    error: Option<String>,
    summary: serde_json::Value,
}

async fn prepare_and_run(
    rpc: &RpcClient,
    run_id: String,
    payload: RunStartPayload,
    secrets_file: Option<&Path>,
) -> Result<Ran, ContractError> {
    let workspace = Workspace::create(&payload.source, &payload.entrypoint)?;
    let mut step_settings = workspace.step_settings.clone();
    step_settings.extend(payload.step_settings);
    let placeholders = secret_placeholders(&payload.secret_names)?;
    let store = Arc::new(CoordinatorRunStore::new(rpc.clone())?);
    let relocation = Relocation {
        root: workspace.path().to_owned(),
    };
    // uwe refuses a run id that it knows, so it hears nothing of earlier starts of this run: the
    // node answers their finished tasks by content and goes on with the running ones.
    let earlier_runs = lineage_pages(&run_id, &payload.prior_log_pages);
    store.replay_log_pages(earlier_runs, &relocation)?;
    store.follow_changes(logged_starts(&run_id, &payload.prior_log_pages).1);
    let resumed = payload.resume_lineage.filter(|run| *run != run_id);
    let steps = composed::step_matches(&workspace.entry, &step_settings, &payload.step_names)
        .map_err(ContractError::workflow)?;
    let allowed_steps = composed::allowed_network_steps(&steps).map_err(ContractError::workflow)?;
    let backend = CoordinatorBackend::new(
        rpc.clone(),
        run_id.clone(),
        workspace.scratch(),
        steps,
        placeholders.clone(),
        payload.gathers_files,
        store.clone(),
    );
    let fetched = backend.fetched_files();
    let mut settings = workspace.settings(payload.language, &SecretValues::default())?;
    if !placeholders.is_empty() {
        let file = secrets_file.map_or_else(|| workspace.path().join("secrets.json"), Into::into);
        write_placeholders(&file, &placeholders)?;
        if let Some(isolation) = settings.isolation.as_mut() {
            isolation.secret_store = true;
        }
    }
    settings.run_id = Some(run_id);
    settings.host_executor = Some(HostExecutor::new(Arc::new(backend)).with_secrets());
    settings.host_storage.insert(
        0,
        HostStorage::new(Arc::new(CoordinatorStorage::new(rpc.clone()))),
    );
    settings.run_store = Some(store.clone());
    settings.journal_store = Some(Arc::new(MemoryJournal::new()));
    settings.pinned_images = payload.pinned_images.into_iter().collect();
    settings.cache_namespace = payload.cache_namespace;
    // uwe resumes no run of another cache namespace, as a repeated run has one of its own.
    settings.resume = resumed
        .filter(|run| store.cache_namespace(run).ok() == Some(settings.cache_namespace.clone()))
        .map(uwe::Resume::Run);
    settings.max_pending = payload.max_pending.map(|pending| pending as usize);
    if payload.network_isolated {
        settings.network = Some(NetworkRule {
            none_by_default: true,
            allowed_steps,
        });
    }
    if !payload.inputs.is_null() {
        settings.inputs = Some(payload.inputs);
    }
    settings.params = payload.params;
    settings.listener = Some(listener(rpc.clone()));
    let printer = rpc.clone();
    settings.print_sink = Some(PrintSink::new(move |text| {
        printer.emit(LiveWorkflowEvent::Printed {
            text: text.to_owned(),
        });
    }));
    settings.cancel = rpc.cancel_token();
    let request = RunRequest {
        settings,
        policy: Policy::Relaxed,
    };
    let run = request
        .run()
        .await
        .map_err(|failure| ContractError::workflow(failure.to_string()))?;
    let mut outputs = run.outputs;
    if run.execution.error.is_none() && !rpc.cancel_token().is_cancelled() {
        let delivered = (store.deliveries(&run.id))
            .map_err(|error| ContractError::internal(format!("read deliveries: {error}")))?;
        let delivered = delivered.into_iter().map(|item| item.target).collect();
        // The delivery gives the files in the outputs their new addresses.
        let values = (outputs.as_ref()).and_then(|all| result_values(all, &delivered));
        deliver_outputs(
            rpc,
            workspace.path(),
            store.as_ref(),
            &run.id,
            &fetched,
            payload.output_prefix.as_deref(),
            outputs.as_mut(),
        )
        .await?;
        if !rpc.cancel_token().is_cancelled()
            && let Some(values) = values
            && let Err(error) = store.append_results(&run.id, values).await
        {
            tracing::warn!(%error, "the host did not keep the result values of the run");
        }
    }
    let nodes = &run.execution.graph.nodes;
    let failed = (nodes.iter())
        .filter(|node| node.accepted != Some(true) && node.exit_code.is_some_and(|code| code != 0))
        .count();
    Ok(Ran {
        error: run.execution.error.as_ref().map(ToString::to_string),
        summary: json!({
            "run_id": run.id,
            "outputs": outputs,
            "tasks": nodes.len(),
            "failed_tasks": failed,
        }),
    })
}

/// One declared local output collected from `run.outputs`, with optional parent-dir prefix.
#[derive(Clone, Debug, PartialEq, Eq)]
struct DeclaredOutput {
    source: String,
    target_path: Option<String>,
    parent_dir: Option<String>,
    basename: Option<String>,
}

/// One declared output directory that does not exist locally but lists children to deliver.
#[derive(Clone, Debug, PartialEq, Eq)]
struct MissingDir {
    raw_target: String,
    target_path: String,
    parent_scope: Option<String>,
    basename: Option<String>,
}

/// Scoped lookup key so one local file delivered under two parents keeps both receipts.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
struct ReceiptKey {
    scope: Option<String>,
    basename: Option<String>,
    path: String,
}

fn trim_slash(path: &str) -> &str {
    let trimmed = path.trim_end_matches('/');
    if trimmed.is_empty() { path } else { trimmed }
}

fn same_object(first: &str, second: &str) -> bool {
    if trim_slash(first) == trim_slash(second) {
        return true;
    }
    match (std::fs::canonicalize(first), std::fs::canonicalize(second)) {
        (Ok(a), Ok(b)) => a == b,
        _ => false,
    }
}

/// Exact-keyed table with an unambiguous canonical-path fallback for symlinks.
#[derive(Default)]
struct ReceiptTable {
    exact: HashMap<ReceiptKey, String>,
    fallback: HashMap<ReceiptKey, Option<String>>,
}

impl ReceiptTable {
    fn insert(&mut self, mut key: ReceiptKey, value: String) {
        key.path = trim_slash(&key.path).to_owned();
        self.exact.insert(key, value);
    }

    fn insert_fallback(&mut self, mut key: ReceiptKey, value: String) {
        key.path = trim_slash(&key.path).to_owned();
        self.fallback
            .entry(key)
            .and_modify(|slot| {
                if slot.as_deref() != Some(value.as_str()) {
                    *slot = None;
                }
            })
            .or_insert(Some(value));
    }

    fn lookup(&self, scope: Option<&str>, basename: Option<&str>, raw: &str) -> Option<String> {
        let norm = trim_slash(raw);
        let try_exact = |base: Option<&str>| {
            self.exact
                .get(&ReceiptKey {
                    scope: scope.map(str::to_owned),
                    basename: base.map(str::to_owned),
                    path: norm.to_owned(),
                })
                .cloned()
        };
        if let Some(hit) = try_exact(basename) {
            return Some(hit);
        }
        if basename.is_some()
            && let Some(hit) = try_exact(None)
        {
            return Some(hit);
        }
        let canon = std::fs::canonicalize(raw)
            .ok()
            .map(|p| p.to_string_lossy().into_owned())?;
        let canon_norm = trim_slash(&canon);
        let try_fb = |base: Option<&str>| {
            self.fallback
                .get(&ReceiptKey {
                    scope: scope.map(str::to_owned),
                    basename: base.map(str::to_owned),
                    path: canon_norm.to_owned(),
                })
                .and_then(|slot| slot.clone())
        };
        try_fb(basename).or_else(|| basename.and_then(|_| try_fb(None)))
    }
}

/// Delivered URIs and directory scopes used to rewrite workflow output locations.
#[derive(Default)]
struct Receipts {
    locations: ReceiptTable,
    scopes: ReceiptTable,
    walked: HashSet<String>,
}

impl Receipts {
    fn insert(&mut self, key: ReceiptKey, location: String) {
        self.locations.insert(key, location);
    }

    fn insert_fallback(&mut self, key: ReceiptKey, location: String) {
        self.locations.insert_fallback(key, location);
    }

    fn insert_scope(&mut self, key: ReceiptKey, target_path: String) {
        self.scopes.insert(key, target_path);
    }

    fn scope_fallback(&mut self, key: ReceiptKey, target_path: String) {
        self.scopes.insert_fallback(key, target_path);
    }

    fn mark_walked(&mut self, scope: String) {
        self.walked.insert(scope);
    }

    fn is_walked(&self, scope: &str) -> bool {
        self.walked.contains(scope)
    }

    fn get(&self, scope: Option<&str>, basename: Option<&str>, loc: &str) -> Option<String> {
        let raw = local_location(loc)?;
        self.locations.lookup(scope, basename, &raw)
    }

    fn get_raw(&self, scope: Option<&str>, basename: Option<&str>, raw: &str) -> Option<String> {
        self.locations.lookup(scope, basename, raw)
    }

    fn child_scope(
        &self,
        scope: Option<&str>,
        basename: Option<&str>,
        raw: &str,
    ) -> Option<String> {
        self.scopes.lookup(scope, basename, raw)
    }
}

/// One local file to deliver to the host under `target_path`.
struct PendingFile {
    local: PathBuf,
    raw_targets: Vec<ReceiptKey>,
    fallback_targets: Vec<ReceiptKey>,
    parent_dir: Option<String>,
    target_path: String,
    remote_hint: Option<String>,
}

/// One declared output directory tracked so its summary location gets the output prefix.
struct OutputDir {
    raw_targets: Vec<String>,
    canonical: PathBuf,
    parent_scope: Option<String>,
    listing_scope: Option<String>,
    basename: Option<String>,
    target_path: String,
    leaf_empty: bool,
}

/// Planned local files, existing directories and missing parent directories for delivery.
struct DeliveryPlan {
    files: BTreeMap<String, PendingFile>,
    dirs: Vec<OutputDir>,
    missing_dirs: Vec<MissingDir>,
}

/// Resolves declared workflow outputs into concrete delivery destinations under `root`.
fn plan_outputs(
    root: &Path,
    canonical_root: &Path,
    deliveries: &[run_database::Delivered],
    outputs: Option<&Value>,
) -> Result<DeliveryPlan, ContractError> {
    let mut delivery_sources: HashMap<String, String> = HashMap::new();
    for item in deliveries {
        let key = local_location(&item.target).unwrap_or_else(|| item.target.clone());
        delivery_sources.insert(key.clone(), item.location.clone());
        if let Ok(canon) = std::fs::canonicalize(&key) {
            delivery_sources.insert(canon.to_string_lossy().into_owned(), item.location.clone());
        }
    }
    let mut declared = Vec::new();
    let mut missing_dirs = Vec::new();
    if let Some(value) = outputs {
        collect_output_paths(
            value,
            root,
            canonical_root,
            None,
            &mut declared,
            &mut missing_dirs,
        );
    }
    let raw: Vec<(DeclaredOutput, Option<String>)> = match declared.is_empty() {
        false => declared
            .into_iter()
            .filter(|item| !served(&item.source))
            .map(|item| {
                let loc = delivery_sources.get(&item.source).cloned().or_else(|| {
                    std::fs::canonicalize(&item.source).ok().and_then(|canon| {
                        delivery_sources
                            .get(&canon.to_string_lossy().into_owned())
                            .cloned()
                    })
                });
                (item, loc)
            })
            .collect(),
        true => deliveries
            .iter()
            .filter(|item| !served(&item.target))
            .map(|item| {
                let target = local_location(&item.target).unwrap_or_else(|| item.target.clone());
                (
                    DeclaredOutput {
                        source: target,
                        target_path: None,
                        parent_dir: None,
                        basename: None,
                    },
                    Some(item.location.clone()),
                )
            })
            .collect(),
    };
    // The object with its version that a local file is, which goes on as it is.
    let remote = |location: Option<&String>| {
        location
            .filter(|loc| served(loc) && storage::has_version(loc))
            .cloned()
    };
    let mut by_target: BTreeMap<String, PendingFile> = BTreeMap::new();
    let mut dirs: Vec<OutputDir> = Vec::new();
    for (item, location) in raw {
        let default_rel = relative_target(&item.source, root, canonical_root)?;
        check_path(&default_rel)?;
        let target_path = item.target_path.unwrap_or(default_rel);
        let remote_hint = remote(location.as_ref());
        let source = resolve_source(&item.source, location.as_deref(), canonical_root)?;
        let meta = std::fs::metadata(&source).map_err(|error| {
            ContractError::internal(format!("cannot read output {target_path}: {error}"))
        })?;
        if meta.is_dir() {
            check_path(&target_path)?;
            let mut entries = Vec::new();
            let mut sub_dirs = Vec::new();
            walk_output(
                &source,
                &target_path,
                canonical_root,
                &mut entries,
                &mut sub_dirs,
            )?;
            let target_base = Path::new(&item.source);
            let copy_scope = Some(target_path.clone());
            for (logical, canonical, rel) in entries {
                check_path(&rel)?;
                let parent_dir = rel
                    .rsplit_once('/')
                    .map(|(parent, _)| parent.to_owned())
                    .or_else(|| Some(target_path.clone()));
                // Scope all descendants to this walked copy root and key exact logical paths first
                // so symlinks sharing a canonical target keep distinct receipts.
                let mut raw_targets = vec![ReceiptKey {
                    scope: copy_scope.clone(),
                    basename: None,
                    path: logical.to_string_lossy().into_owned(),
                }];
                if let Ok(inner) = logical.strip_prefix(&source) {
                    let joined = ReceiptKey {
                        scope: copy_scope.clone(),
                        basename: None,
                        path: target_base.join(inner).to_string_lossy().into_owned(),
                    };
                    if !raw_targets.contains(&joined) {
                        raw_targets.push(joined);
                    }
                }
                let fallback_targets = vec![ReceiptKey {
                    scope: copy_scope.clone(),
                    basename: None,
                    path: canonical.to_string_lossy().into_owned(),
                }];
                let known = delivery_sources.get(logical.to_string_lossy().as_ref());
                add_pending(
                    &mut by_target,
                    PendingFile {
                        local: canonical,
                        raw_targets,
                        fallback_targets,
                        parent_dir,
                        target_path: rel,
                        remote_hint: remote(known),
                    },
                )?;
            }
            for (sub_logical, sub_canon, sub_rel) in sub_dirs {
                check_path(&sub_rel)?;
                let mut raw_targets = vec![sub_logical.to_string_lossy().into_owned()];
                if let Ok(inner) = sub_logical.strip_prefix(&source) {
                    let joined = target_base.join(inner).to_string_lossy().into_owned();
                    if !raw_targets.contains(&joined) {
                        raw_targets.push(joined);
                    }
                }
                let leaf_empty = is_empty_dir(&sub_canon);
                dirs.push(OutputDir {
                    raw_targets,
                    canonical: sub_canon,
                    parent_scope: copy_scope.clone(),
                    listing_scope: None,
                    basename: None,
                    target_path: sub_rel,
                    leaf_empty,
                });
            }
            let leaf_empty = is_empty_dir(&source);
            dirs.push(OutputDir {
                raw_targets: vec![item.source],
                canonical: source,
                parent_scope: item.parent_dir,
                listing_scope: copy_scope,
                basename: item.basename,
                target_path,
                leaf_empty,
            });
        } else if meta.is_file() {
            check_path(&target_path)?;
            let raw_key = ReceiptKey {
                scope: item.parent_dir.clone(),
                basename: item.basename.clone(),
                path: item.source,
            };
            let canon_key = ReceiptKey {
                scope: item.parent_dir.clone(),
                basename: item.basename,
                path: source.to_string_lossy().into_owned(),
            };
            let fallback_targets = vec![canon_key];
            add_pending(
                &mut by_target,
                PendingFile {
                    local: source,
                    raw_targets: vec![raw_key],
                    fallback_targets,
                    parent_dir: item.parent_dir,
                    target_path,
                    remote_hint,
                },
            )?;
        }
    }
    Ok(DeliveryPlan {
        files: by_target,
        dirs,
        missing_dirs,
    })
}

fn add_pending(
    by_target: &mut BTreeMap<String, PendingFile>,
    file: PendingFile,
) -> Result<(), ContractError> {
    if let Some(existing) = by_target.get_mut(&file.target_path) {
        if existing.local != file.local {
            return Err(ContractError::invalid(format!(
                "conflicting outputs target {}",
                file.target_path
            )));
        }
        for key in file.raw_targets {
            if !existing.raw_targets.contains(&key) {
                existing.raw_targets.push(key);
            }
        }
        for key in file.fallback_targets {
            if !existing.fallback_targets.contains(&key) {
                existing.fallback_targets.push(key);
            }
        }
        if existing.remote_hint.is_none() {
            existing.remote_hint = file.remote_hint;
        }
        return Ok(());
    }
    by_target.insert(file.target_path.clone(), file);
    Ok(())
}

/// Records one delivered child under its directory and every ancestor directory prefix.
fn record_sample(
    samples: &mut HashMap<String, (String, String)>,
    parent_dir: Option<&str>,
    delivered_rel: &str,
    location: &str,
) {
    let Some(mut cur) = parent_dir else {
        return;
    };
    while !cur.is_empty() {
        samples
            .entry(cur.to_owned())
            .or_insert_with(|| (delivered_rel.to_owned(), location.to_owned()));
        match cur.rsplit_once('/') {
            Some((head, _)) => cur = head,
            None => break,
        }
    }
}

/// Registers one delivered directory receipt and its listing scope for descendant lookups.
fn register_dir(dir: OutputDir, prefix: String, receipts: &mut Receipts) {
    for raw in dir.raw_targets {
        let raw_key = ReceiptKey {
            scope: dir.parent_scope.clone(),
            basename: dir.basename.clone(),
            path: raw,
        };
        receipts.insert(raw_key.clone(), prefix.clone());
        if let Some(scope) = &dir.listing_scope {
            receipts.insert_scope(raw_key, scope.clone());
        }
    }
    let canon_key = ReceiptKey {
        scope: dir.parent_scope,
        basename: dir.basename,
        path: dir.canonical.to_string_lossy().into_owned(),
    };
    receipts.insert_fallback(canon_key.clone(), prefix);
    if let Some(scope) = dir.listing_scope {
        receipts.scope_fallback(canon_key, scope.clone());
        receipts.mark_walked(scope);
    }
}

/// Populates missing-directory receipts only from children actually delivered beneath each prefix.
fn finish_missing(
    missing_dirs: Vec<MissingDir>,
    dir_sample: &HashMap<String, (String, String)>,
    output_base: Option<&str>,
    receipts: &mut Receipts,
) {
    for dir in missing_dirs {
        let Some((rel, loc)) = dir_sample.get(&dir.target_path) else {
            continue;
        };
        let prefix = output_prefix(loc, rel, &dir.target_path)
            .or_else(|| output_base.map(|base| prefix_for(base, &dir.target_path)))
            .unwrap_or_else(|| format!("{}/", dir.target_path.trim_end_matches('/')));
        let key = ReceiptKey {
            scope: dir.parent_scope,
            basename: dir.basename,
            path: dir.raw_target,
        };
        receipts.insert(key.clone(), prefix);
        receipts.insert_scope(key, dir.target_path);
    }
}

/// Delivers every declared workflow output written into the coordinator workspace to the host and
/// waits for its receipt before the run may report success.
async fn deliver_outputs(
    rpc: &RpcClient,
    root: &Path,
    store: &CoordinatorRunStore,
    run_id: &str,
    fetched: &FetchedFiles,
    output_base: Option<&str>,
    outputs: Option<&mut Value>,
) -> Result<(), ContractError> {
    let canonical_root = std::fs::canonicalize(root)
        .map_err(|error| ContractError::internal(format!("workspace root: {error}")))?;
    let deliveries = store
        .deliveries(run_id)
        .map_err(|error| ContractError::internal(format!("read deliveries: {error}")))?;
    let deliveries = store.counting(deliveries);
    let plan = plan_outputs(root, &canonical_root, &deliveries, outputs.as_deref())?;
    let mut receipts = Receipts::default();
    let mut dir_sample: HashMap<String, (String, String)> = HashMap::new();
    let mut any_sample: Option<(String, String)> = None;
    for (index, item) in plan.files.into_values().enumerate() {
        if rpc.cancel_token().is_cancelled() {
            return Ok(());
        }
        let maker = store.maker(run_id, None, &item.local);
        let source_ref = match item.remote_hint {
            Some(remote) => remote,
            // An upload would count a second time against the storage of the group.
            None => match match_fetched(&item.local, maker, fetched, 0) {
                Some(remote) => remote,
                None => {
                    let staging = format!("{STAGING_SCHEME}deliveries/{index}");
                    match storage::upload_file(rpc, &item.local, &staging).await {
                        Err(ContractError::Cancelled { .. }) => return Ok(()),
                        receipt => receipt?.address,
                    }
                }
            },
        };
        let call = HostRpcRequest::DeliverOutput {
            source_ref,
            target_path: item.target_path.clone(),
            create_only: item.raw_targets.iter().any(|key| store.keeps(&key.path)),
        };
        let Some(location) = deliver(rpc, call, &item.target_path).await? else {
            return Ok(());
        };
        if any_sample.is_none() {
            any_sample = Some((item.target_path.clone(), location.clone()));
        }
        record_sample(
            &mut dir_sample,
            item.parent_dir.as_deref(),
            &item.target_path,
            &location,
        );
        for raw_key in item.raw_targets {
            receipts.insert(raw_key, location.clone());
        }
        for fb_key in item.fallback_targets {
            receipts.insert_fallback(fb_key, location.clone());
        }
    }
    for dir in plan.dirs {
        let prefix = if dir.leaf_empty {
            if rpc.cancel_token().is_cancelled() {
                return Ok(());
            }
            let call = HostRpcRequest::DeliverOutput {
                source_ref: String::new(),
                target_path: format!("{}/", dir.target_path.trim_end_matches('/')),
                create_only: dir.raw_targets.iter().any(|path| store.keeps(path)),
            };
            let clean = dir.target_path.trim_end_matches('/');
            let Some(location) = deliver(rpc, call, clean).await? else {
                return Ok(());
            };
            if any_sample.is_none() {
                any_sample = Some((clean.to_owned(), location.clone()));
            }
            let parent = clean.rsplit_once('/').map(|(head, _)| head);
            record_sample(&mut dir_sample, parent, clean, &location);
            location
        } else {
            dir_sample
                .get(&dir.target_path)
                .and_then(|(rel, loc)| output_prefix(loc, rel, &dir.target_path))
                .or_else(|| output_base.map(|base| prefix_for(base, &dir.target_path)))
                .or_else(|| {
                    any_sample
                        .as_ref()
                        .and_then(|(rel, loc)| output_prefix(loc, rel, &dir.target_path))
                })
                .unwrap_or_else(|| format!("{}/", dir.target_path.trim_end_matches('/')))
        };
        register_dir(dir, prefix, &mut receipts);
    }
    finish_missing(plan.missing_dirs, &dir_sample, output_base, &mut receipts);
    if let Some(value) = outputs {
        rewrite_locations(value, &receipts, None);
    }
    Ok(())
}

/// Delivers one result and asks again for a while when the host cannot take it, as the node that
/// keeps it may be away. `None` when the run is cancelled meanwhile.
async fn deliver(
    rpc: &RpcClient,
    call: HostRpcRequest,
    path: &str,
) -> Result<Option<String>, ContractError> {
    let cancel = rpc.cancel_token();
    let (mut pause, mut end) = (FIRST_PAUSE, None);
    loop {
        let message = match rpc.call(call.clone()).await {
            Ok(HostRpcResult::Delivered { location }) => return Ok(Some(location)),
            Ok(other) => {
                return Err(ContractError::invalid(format!(
                    "unexpected delivery answer {other:?}"
                )));
            }
            Err(ContractError::Internal { message }) if !rpc.is_closed() => message,
            Err(error) => return Err(error),
        };
        let now = Instant::now();
        if end.is_none() {
            let text = format!("Waiting to write the result {path}: {message}");
            rpc.emit(LiveWorkflowEvent::Printed { text });
        }
        let left = end.get_or_insert(now + PATIENCE).duration_since(now);
        if left.is_zero() {
            return Err(ContractError::internal(format!(
                "The result {path} could not be written. Resume the run later. {message}"
            )));
        }
        tokio::select! {
            () = cancel.cancelled() => return Ok(None),
            () = tokio::time::sleep(pause.min(left)) => {}
        }
        pause = (pause * 2).min(LONGEST_PAUSE);
    }
}

fn is_empty_dir(path: &Path) -> bool {
    std::fs::read_dir(path)
        .ok()
        .and_then(|mut iter| iter.next())
        .is_none()
}

/// Non-file workflow results by name, leaving out every entry that is or contains a file or folder:
/// an object of its class or, as WDL and Galaxy write it, the text of a target in `delivered`.
fn result_values(outputs: &Value, delivered: &HashSet<String>) -> Option<Map<String, Value>> {
    let values: Map<String, Value> = outputs
        .as_object()?
        .iter()
        .filter(|(_, value)| !contains_file(value, delivered))
        .map(|(name, value)| (name.clone(), value.clone()))
        .collect();
    (!values.is_empty()).then_some(values)
}

fn contains_file(value: &Value, delivered: &HashSet<String>) -> bool {
    match value {
        Value::Object(map) => {
            matches!(
                map.get("class").and_then(Value::as_str),
                Some("File" | "Directory")
            ) || (map.values()).any(|value| contains_file(value, delivered))
        }
        Value::Array(items) => (items.iter()).any(|value| contains_file(value, delivered)),
        Value::String(text) => delivered.contains(text),
        _ => false,
    }
}

/// Formats a delivered directory URI beneath the run's configured output base.
fn prefix_for(base: &str, dir_path: &str) -> String {
    let base = base.trim_end_matches('/');
    let rel = aruna_workflow_contract::host::encode_key(dir_path.trim_end_matches('/'));
    match rel.is_empty() {
        true => format!("{base}/"),
        false => format!("{base}/{rel}/"),
    }
}

/// Derives the delivered output prefix for `dir_path` from one delivered file receipt.
fn output_prefix(location: &str, delivered_rel: &str, dir_path: &str) -> Option<String> {
    let without_query = location
        .split_once('?')
        .map_or(location, |(head, _)| head)
        .trim_end_matches('/');
    let clean_rel = delivered_rel.trim_end_matches('/');
    let encoded_rel = aruna_workflow_contract::host::encode_key(clean_rel);
    let base = without_query
        .strip_suffix(&format!("/{encoded_rel}"))
        .or_else(|| without_query.strip_suffix(&format!("/{clean_rel}")))?;
    let encoded_dir = aruna_workflow_contract::host::encode_key(dir_path.trim_end_matches('/'));
    Some(format!("{base}/{encoded_dir}/"))
}

/// Converts a `file://` URI (percent-decoding UTF-8) or plain local path into a filesystem path.
fn local_location(loc: &str) -> Option<String> {
    if let Some(rest) = loc.strip_prefix("file://") {
        let path = rest
            .strip_prefix("localhost")
            .filter(|p| p.starts_with('/'))
            .unwrap_or(rest);
        let decoded = aruna_workflow_contract::host::decode_key(path)?;
        return (!decoded.contains('\0')).then_some(decoded);
    }
    Some(loc.to_owned())
}

fn usable_path(map: &serde_json::Map<String, Value>, field: &str) -> Option<String> {
    map.get(field)
        .and_then(Value::as_str)
        .filter(|loc| !loc.is_empty() && !loc.starts_with("_:"))
        .and_then(local_location)
}

fn entry_basename(map: &serde_json::Map<String, Value>) -> Option<String> {
    map.get("basename")
        .and_then(Value::as_str)
        .filter(|name| {
            !name.is_empty()
                && *name != "."
                && *name != ".."
                && !name.contains('/')
                && !name.contains('\\')
        })
        .map(str::to_owned)
}

fn child_name(map: Option<&serde_json::Map<String, Value>>, path: &str) -> Option<String> {
    if let Some(base) = map.and_then(entry_basename) {
        return Some(base);
    }
    let name = Path::new(path).file_name().and_then(|n| n.to_str())?;
    if name.is_empty() || name == "." || name == ".." || name.contains('/') || name.contains('\\') {
        return None;
    }
    Some(name.to_owned())
}

/// Collects file and directory output paths (including `secondaryFiles`) from `run.outputs`.
fn collect_output_paths(
    value: &Value,
    root: &Path,
    canonical_root: &Path,
    parent_dir: Option<&str>,
    out: &mut Vec<DeclaredOutput>,
    missing_dirs: &mut Vec<MissingDir>,
) {
    match value {
        Value::Array(items) => items.iter().for_each(|item| {
            collect_output_paths(item, root, canonical_root, parent_dir, out, missing_dirs);
        }),
        Value::Object(map) => {
            let class = map.get("class").and_then(Value::as_str);
            let is_entry = matches!(class, Some("File" | "Directory"));
            let basename = is_entry.then(|| entry_basename(map)).flatten();
            let entry_path = match is_entry {
                true => usable_path(map, "location").or_else(|| usable_path(map, "path")),
                false => None,
            };
            let walked_dir = class == Some("Directory")
                && entry_path
                    .as_deref()
                    .is_some_and(|p| !served(p) && Path::new(p).is_dir());
            let has_listing = class == Some("Directory")
                && map
                    .get("listing")
                    .and_then(Value::as_array)
                    .is_some_and(|items| !items.is_empty());
            let mut list_parent = parent_dir.map(str::to_owned);
            match (class, entry_path) {
                (Some("Directory"), Some(path)) if !walked_dir && has_listing => {
                    if !served(&path) {
                        let dir_rel = match parent_dir {
                            Some(parent) => {
                                child_name(Some(map), &path).map(|name| format!("{parent}/{name}"))
                            }
                            None => relative_target(&path, root, canonical_root).ok(),
                        };
                        if let Some(rel) = dir_rel.filter(|rel| check_path(rel).is_ok()) {
                            missing_dirs.push(MissingDir {
                                raw_target: path,
                                target_path: rel.clone(),
                                parent_scope: parent_dir.map(str::to_owned),
                                basename: basename.clone(),
                            });
                            list_parent = Some(rel);
                        }
                    }
                }
                (Some("Directory"), None) if has_listing => {
                    if let (Some(parent), Some(base)) = (parent_dir, basename.as_deref()) {
                        let nested = format!("{parent}/{base}");
                        if check_path(&nested).is_ok() {
                            list_parent = Some(nested);
                        }
                    }
                }
                (_, Some(path)) => {
                    let target_path = parent_dir.and_then(|parent| {
                        let name = child_name(Some(map), &path)?;
                        let rel = format!("{parent}/{name}");
                        check_path(&rel).ok().map(|()| rel)
                    });
                    out.push(DeclaredOutput {
                        source: path,
                        target_path,
                        parent_dir: parent_dir.map(str::to_owned),
                        basename,
                    });
                }
                _ => {}
            }
            for (key, item) in map {
                if is_entry && matches!(key.as_str(), "location" | "path") {
                    continue;
                }
                if walked_dir && key == "listing" {
                    continue;
                }
                let next_parent = match key == "listing" && class == Some("Directory") {
                    true => list_parent.as_deref(),
                    false => parent_dir,
                };
                collect_output_paths(item, root, canonical_root, next_parent, out, missing_dirs);
            }
        }
        Value::String(text) => {
            let Some(path) = local_location(text) else {
                return;
            };
            let candidate = Path::new(&path);
            if candidate.is_absolute()
                && !served(&path)
                && let Ok(rel) = relative_target(&path, root, canonical_root)
                && check_path(&rel).is_ok()
                && candidate.exists()
            {
                let target_path = parent_dir.and_then(|parent| {
                    let name = child_name(None, &path)?;
                    let rel = format!("{parent}/{name}");
                    check_path(&rel).ok().map(|()| rel)
                });
                out.push(DeclaredOutput {
                    source: path,
                    target_path,
                    parent_dir: parent_dir.map(str::to_owned),
                    basename: None,
                });
            }
        }
        _ => {}
    }
}

fn rewrite_locations(value: &mut Value, receipts: &Receipts, scope: Option<&str>) {
    match value {
        Value::Array(items) => items
            .iter_mut()
            .for_each(|item| rewrite_locations(item, receipts, scope)),
        Value::Object(map) => {
            let class = map.get("class").and_then(Value::as_str);
            let is_dir = class == Some("Directory");
            let is_entry = matches!(class, Some("File" | "Directory"));
            let basename = is_entry.then(|| entry_basename(map)).flatten();
            let loc_raw = is_entry.then(|| usable_path(map, "location")).flatten();
            let path_raw = is_entry.then(|| usable_path(map, "path")).flatten();
            let alias = match (loc_raw.as_deref(), path_raw.as_deref()) {
                (Some(loc), Some(path)) => same_object(loc, path),
                _ => false,
            };
            let loc_uri = loc_raw
                .as_deref()
                .and_then(|raw| receipts.get_raw(scope, basename.as_deref(), raw));
            let path_uri = path_raw
                .as_deref()
                .and_then(|raw| receipts.get_raw(scope, basename.as_deref(), raw));
            let list_scope = match is_dir {
                true => match (loc_raw.as_deref(), path_raw.as_deref()) {
                    (Some(loc), Some(path)) => receipts
                        .child_scope(scope, basename.as_deref(), loc)
                        .or_else(|| {
                            alias
                                .then(|| receipts.child_scope(scope, basename.as_deref(), path))
                                .flatten()
                        })
                        .or_else(|| scope.map(str::to_owned)),
                    (Some(raw), None) | (None, Some(raw)) => receipts
                        .child_scope(scope, basename.as_deref(), raw)
                        .or_else(|| scope.map(str::to_owned)),
                    (None, None) => match (scope, basename.as_deref()) {
                        (Some(parent), Some(_)) if receipts.is_walked(parent) => {
                            Some(parent.to_owned())
                        }
                        (Some(parent), Some(base)) => Some(format!("{parent}/{base}")),
                        _ => scope.map(str::to_owned),
                    },
                },
                false => scope.map(str::to_owned),
            };
            for (key, item) in map.iter_mut() {
                if is_entry
                    && matches!(key.as_str(), "location" | "path")
                    && let Value::String(text) = item
                {
                    let usable = !text.is_empty() && !text.starts_with("_:") && !served(text);
                    if usable {
                        let delivered = match (key.as_str(), alias) {
                            ("location" | "path", true) => {
                                loc_uri.clone().or_else(|| path_uri.clone())
                            }
                            ("location", false) => loc_uri.clone(),
                            ("path", false) => path_uri.clone(),
                            _ => None,
                        };
                        if let Some(delivered) = delivered {
                            *text = delivered;
                        }
                    }
                    continue;
                }
                let next_scope = match key == "listing" && is_dir {
                    true => list_scope.as_deref(),
                    false => scope,
                };
                rewrite_locations(item, receipts, next_scope);
            }
        }
        Value::String(text) => {
            if let Some(delivered) = receipts.get(scope, None, text) {
                *text = delivered;
            }
        }
        _ => {}
    }
}

fn relative_target(
    target: &str,
    root: &Path,
    canonical_root: &Path,
) -> Result<String, ContractError> {
    let path = Path::new(target);
    let bases = [
        root.join("outputs"),
        root.join("launch"),
        root.join("workflow"),
        canonical_root.join("outputs"),
        canonical_root.join("launch"),
        canonical_root.join("workflow"),
    ];
    for base in &bases {
        if let Ok(rel) = path.strip_prefix(base) {
            let text = rel.to_string_lossy().into_owned();
            if !text.is_empty() {
                return Ok(text);
            }
        }
    }
    if !path.is_absolute() {
        return Ok(target.trim_start_matches("./").to_owned());
    }
    Err(ContractError::invalid(format!(
        "output target {target} lies outside the workflow output roots"
    )))
}

fn resolve_source(
    target: &str,
    location: Option<&str>,
    canonical_root: &Path,
) -> Result<PathBuf, ContractError> {
    let target_path = Path::new(target);
    let candidate = match target_path.exists() {
        true => target_path,
        false => match location.filter(|loc| !served(loc)) {
            Some(loc) => Path::new(loc),
            None => target_path,
        },
    };
    let canonical = std::fs::canonicalize(candidate)
        .map_err(|error| ContractError::internal(format!("output {target} is missing: {error}")))?;
    if !canonical.starts_with(canonical_root) {
        return Err(ContractError::invalid(format!(
            "output {target} escapes the coordinator workspace"
        )));
    }
    Ok(canonical)
}

fn walk_output(
    dir: &Path,
    prefix: &str,
    canonical_root: &Path,
    files: &mut Vec<(PathBuf, PathBuf, String)>,
    dirs: &mut Vec<(PathBuf, PathBuf, String)>,
) -> Result<(), ContractError> {
    let mut entries: Vec<_> = std::fs::read_dir(dir)
        .map_err(|error| ContractError::internal(format!("read output dir: {error}")))?
        .collect::<Result<_, _>>()
        .map_err(|error| ContractError::internal(format!("read output entry: {error}")))?;
    entries.sort_by_key(|entry| entry.file_name());
    for entry in entries {
        let name = entry.file_name().to_string_lossy().into_owned();
        let logical = entry.path();
        let canonical = std::fs::canonicalize(&logical)
            .map_err(|error| ContractError::internal(format!("output entry {name}: {error}")))?;
        if !canonical.starts_with(canonical_root) {
            return Err(ContractError::invalid(format!(
                "output {prefix}/{name} escapes the coordinator workspace"
            )));
        }
        let rel = match prefix.is_empty() {
            true => name,
            false => format!("{prefix}/{name}"),
        };
        if canonical.is_dir() {
            dirs.push((logical.clone(), canonical, rel.clone()));
            walk_output(&logical, &rel, canonical_root, files, dirs)?;
        } else if canonical.is_file() {
            files.push((logical, canonical, rel));
        }
    }
    Ok(())
}

/// The address of the downloaded task output that a local file is, if it is one. Up to `upload`
/// bytes a file rather goes up again than gets the address of a wrong one.
pub(crate) fn match_fetched(
    local: &Path,
    maker: Option<String>,
    fetched: &FetchedFiles,
    upload: usize,
) -> Option<String> {
    let key = file_digest(local).ok()?;
    let guard = fetched.lock().unwrap_or_else(PoisonError::into_inner);
    let made = guard.get(&key)?;
    let known = pick_known(made, maker.as_deref(), key.0, upload as u64);
    // An empty file holds nothing that a policy could protect.
    if known.is_none() && key.0 > 0 {
        tracing::warn!(file = %local.display(), "a file with the content of task outputs gets none of their placement policies");
    }
    known.cloned()
}

/// Picks among the outputs of one content the one of the `maker`. A file that none of their makers
/// made counts as a copy of the only output with its content, if there is one.
fn pick_known<'a>(
    made: &'a HashMap<String, String>,
    maker: Option<&str>,
    size: u64,
    upload: u64,
) -> Option<&'a String> {
    let own = maker.and_then(|maker| made.get(maker));
    let any = size > 0 && made.len() == 1 || size > upload;
    own.or_else(|| made.values().min().filter(|_| any))
}

fn file_digest(path: &Path) -> std::io::Result<(u64, [u8; 32])> {
    let mut file = std::fs::File::open(path)?;
    let mut hasher = Sha256::new();
    let mut buffer = [0u8; 64 * 1024];
    let mut size = 0u64;
    loop {
        let read = file.read(&mut buffer)?;
        if read == 0 {
            return Ok((size, hasher.finalize().into()));
        }
        hasher.update(&buffer[..read]);
        size += read as u64;
    }
}

/// Turns uwe's events into live events, with the task counts after each task change.
fn listener(rpc: RpcClient) -> Listener {
    let states: Mutex<HashMap<u64, TaskState>> = Mutex::new(HashMap::new());
    Arc::new(move |event: Event| match event {
        Event::Started { run, time } => rpc.emit(LiveWorkflowEvent::RunStarted {
            run_id: run,
            time_ms: time,
        }),
        Event::Ended { run, time, error } => rpc.emit(LiveWorkflowEvent::RunEnded {
            run_id: run,
            time_ms: time,
            error,
        }),
        Event::Task(task) => {
            let Some(state) = task_state(task.state) else {
                tracing::warn!(
                    task = task.task,
                    "a task state this coordinator does not know"
                );
                return;
            };
            rpc.emit(LiveWorkflowEvent::TaskChanged(TaskChange {
                task_id: task.task,
                name: task.name,
                step: task.step,
                state,
                attempt: task.attempt,
                time_ms: task.time,
                started_ms: task.started,
                ended_ms: task.ended,
                cached: task.cached,
                exit_code: task.exit_code,
                error: task.error,
            }));
            let counts = {
                let mut states = states.lock().unwrap_or_else(PoisonError::into_inner);
                states.insert(task.task, state);
                progress(states.values())
            };
            rpc.emit(LiveWorkflowEvent::Progress(counts));
        }
        Event::Log {
            task,
            attempt,
            stream,
            chunk,
            time,
            ..
        } => rpc.emit(LiveWorkflowEvent::TaskLog {
            task_id: task,
            attempt,
            stream: match stream {
                uwe::run::LogStream::Stdout => LogStream::Stdout,
                uwe::run::LogStream::Stderr => LogStream::Stderr,
            },
            chunk,
            time_ms: time,
        }),
        Event::Usage {
            task,
            attempt,
            cpu_percent,
            memory_bytes,
            time,
            ..
        } => rpc.emit(LiveWorkflowEvent::TaskUsage {
            task_id: task,
            attempt,
            cpu_percent,
            memory_bytes,
            time_ms: time,
        }),
        _ => tracing::debug!("an event this coordinator does not forward"),
    })
}

fn task_state(state: uwe::run::TaskState) -> Option<TaskState> {
    use uwe::run::TaskState as Uwe;
    Some(match state {
        Uwe::Requested => TaskState::Requested,
        Uwe::Started => TaskState::Started,
        Uwe::Retried => TaskState::Retried,
        Uwe::Finished => TaskState::Finished,
        Uwe::Reused => TaskState::Reused,
        Uwe::Failed => TaskState::Failed,
        Uwe::Stopped => TaskState::Stopped,
        _ => return None,
    })
}

fn progress<'a>(states: impl Iterator<Item = &'a TaskState>) -> ProgressCounts {
    let mut counts = ProgressCounts::default();
    for state in states {
        counts.requested += 1;
        match state {
            TaskState::Started | TaskState::Retried => counts.running += 1,
            TaskState::Finished => counts.finished += 1,
            TaskState::Reused => {
                counts.finished += 1;
                counts.cached += 1;
            }
            TaskState::Failed => counts.failed += 1,
            TaskState::Stopped => counts.stopped += 1,
            TaskState::Requested => {}
        }
    }
    counts
}

/// A placeholder per secret name that no workflow can guess: the node puts the real value
/// into the task in its place.
pub fn secret_placeholders(names: &[String]) -> Result<Vec<SecretPlaceholder>, ContractError> {
    if names.is_empty() {
        return Ok(Vec::new());
    }
    let mut nonce = [0u8; 12];
    std::fs::File::open("/dev/urandom")
        .and_then(|mut random| random.read_exact(&mut nonce))
        .map_err(|error| ContractError::internal(format!("no random bytes: {error}")))?;
    let nonce: String = nonce.iter().map(|byte| format!("{byte:02x}")).collect();
    let mut placeholders = Vec::new();
    for name in names {
        let valid = name.chars().enumerate().all(|(index, letter)| {
            letter == '_' || letter.is_ascii_alphabetic() || (index > 0 && letter.is_ascii_digit())
        });
        if name.is_empty() || !valid {
            return Err(ContractError::invalid(format!(
                "{name:?} is no secret name"
            )));
        }
        placeholders.push(SecretPlaceholder {
            name: name.clone(),
            placeholder: format!("__ARUNA_SECRET_{nonce}_{name}__"),
            env_name: None,
        });
    }
    Ok(placeholders)
}

/// Writes the Nextflow secret store of the run with only placeholders, readable by its owner.
pub fn write_placeholders(
    path: &Path,
    placeholders: &[SecretPlaceholder],
) -> Result<(), ContractError> {
    let rows: Vec<_> = (placeholders.iter())
        .map(|secret| json!({"name": secret.name, "value": secret.placeholder}))
        .collect();
    let failed = |error: std::io::Error| {
        ContractError::internal(format!("cannot write the secret store: {error}"))
    };
    let mut file = std::fs::OpenOptions::new()
        .create(true)
        .write(true)
        .truncate(true)
        .mode(0o600)
        .open(path)
        .map_err(failed)?;
    // A file that existed keeps its mode on open, so the mode is set again.
    file.set_permissions(std::fs::Permissions::from_mode(0o600))
        .map_err(failed)?;
    file.write_all(json!(rows).to_string().as_bytes())
        .map_err(failed)?;
    Ok(())
}

#[cfg(test)]
#[path = "runner_tests.rs"]
mod tests;
