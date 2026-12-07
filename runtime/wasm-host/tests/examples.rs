//! Builds each plugin example and runs its cases against one fake group (datasets, objects,
//! answers, secrets, state, copies); ignored by default, a run on purpose needs the toolchains.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex};

use serde_json::{Map, Value, json};

use aruna_plugin_contract::calls::{
    Created, Document, Entry, ErrorKind, Field, FilePage, HostError, Intent, JobStatus, Listing,
    ObjectInfo, ObjectPage, Response, merge_into,
};
use aruna_plugin_contract::permission::Permission;
use aruna_wasm_host::CancellationToken;
use aruna_wasm_host::broker::{
    Broker, CallContext, FileChange, JobCopy, JobDownload, JobTask, JobUpload, MetadataCreate,
    MetadataPatch, SendRequest, StatePut, StateRemove,
};
use aruna_wasm_host::host::wit::aruna::plugin::types::{
    Failure, FailureKind, Trigger, WatchEvent, WebhookDelivery, WebhookRequest,
};
use aruna_wasm_host::limits::RuntimeConfig;
use aruna_wasm_host::runtime::{Compiled, Invocation, InvokeError, Runtime};

use crate::common::{build_example, example_folder, limits, require};

/// Items of one page of a fake listing.
const PAGE: usize = 2;

/// One stored object version; a `marked` one was written by a job with a secret.
#[derive(Clone)]
struct Version {
    id: String,
    content: Vec<u8>,
    marked: bool,
}

/// One dataset: its revision, entity and file entities.
#[derive(Clone, Default)]
struct Stored {
    revision: u64,
    entity: Map<String, Value>,
    files: Vec<Value>,
}

/// A download or upload: what started it, its bucket path, its state and an upload's answer.
#[derive(Clone)]
struct Transfer {
    call: String,
    kind: &'static str,
    path: String,
    state: String,
    reply: Option<(u16, Vec<u8>)>,
    /// A task's report and the objects it wrote.
    report: Option<String>,
    outputs: Vec<String>,
}

#[derive(Default)]
struct State {
    datasets: BTreeMap<String, Stored>,
    /// Datasets the install may read but not write.
    read_only: BTreeSet<String>,
    /// Versions of each object by bucket path, the current one last.
    objects: BTreeMap<String, Vec<Version>>,
    /// Service answers by connection and path: status and body.
    replies: BTreeMap<(String, String), (u16, Vec<u8>)>,
    sent: Vec<SendRequest>,
    values: BTreeMap<String, (u64, Vec<u8>)>,
    versions: u64,
    /// Copies by job id, and the id each run's call ordinal got.
    copies: BTreeMap<String, JobCopy>,
    transfers: BTreeMap<String, Transfer>,
    ids: BTreeMap<(String, u32), String>,
    lines: Vec<String>,
    runs: u64,
}

impl State {
    /// A rerun of the same run reaches the same call ordinal, so it gets the same job back.
    fn job_id(&mut self, cx: &CallContext, intent: &Intent) -> String {
        let count = self.ids.len() + 1;
        let key = (cx.run.clone(), intent.ordinal);
        let id = self
            .ids
            .entry(key)
            .or_insert_with(|| format!("job-{count}"));
        id.clone()
    }

    /// Starts a queued download or upload once per job.
    fn transfer(
        &mut self,
        cx: &CallContext,
        intent: &Intent,
        call: String,
        (kind, path): (&'static str, String),
    ) -> String {
        let id = self.job_id(cx, intent);
        let transfer = Transfer {
            call,
            kind,
            path,
            state: "queued".into(),
            reply: None,
            report: None,
            outputs: Vec::new(),
        };
        self.transfers.entry(id.clone()).or_insert(transfer);
        id
    }
}

/// The fake group every example runs against; the test seeds it and reads what the plugin did.
#[derive(Default)]
struct Group(Mutex<State>);

impl Group {
    fn new() -> Arc<Self> {
        Arc::default()
    }

    fn with<T>(&self, change: impl FnOnce(&mut State) -> T) -> T {
        change(&mut self.0.lock().unwrap())
    }

    /// Stores dataset `id` at revision 1.
    fn dataset(&self, id: &str, entity: Value) {
        let entity = entity.as_object().cloned().unwrap_or_default();
        let stored = Stored {
            revision: 1,
            entity,
            files: Vec::new(),
        };
        self.with(|state| state.datasets.insert(id.into(), stored));
    }

    fn reply(&self, connection: &str, path: &str, status: u16, body: Value) {
        let key = (connection.to_string(), path.to_string());
        let body = body.to_string().into_bytes();
        self.with(|state| state.replies.insert(key, (status, body)));
    }

    fn entity(&self, id: &str) -> Value {
        Value::Object(self.with(|state| state.datasets[id].entity.clone()))
    }

    /// What the plugin sent: connection, path and the body as JSON, or null.
    fn sent(&self) -> Vec<(String, String, Value)> {
        let sent = self.with(|state| state.sent.clone());
        let body =
            |request: &SendRequest| serde_json::from_slice(&request.body).unwrap_or_default();
        let sent = sent.iter().map(|request| {
            (
                request.connection.clone(),
                request.path.clone(),
                body(request),
            )
        });
        sent.collect()
    }

    fn read_only(&self, id: &str) {
        self.with(|state| state.read_only.insert(id.into()));
    }

    /// Stores a new current version `id` of the object at `path`.
    fn object(&self, path: &str, id: &str, content: &[u8]) {
        let version = Version {
            id: id.into(),
            content: content.to_vec(),
            marked: false,
        };
        self.with(|state| state.objects.entry(path.into()).or_default().push(version));
    }

    fn files(&self, id: &str) -> Vec<Value> {
        self.with(|state| state.datasets[id].files.clone())
    }

    fn copies(&self) -> Vec<JobCopy> {
        self.with(|state| state.copies.values().cloned().collect())
    }

    /// The downloads and uploads started, in job order.
    fn transfers(&self) -> Vec<String> {
        let transfers = self.with(|state| state.transfers.clone());
        transfers
            .into_values()
            .map(|transfer| transfer.call)
            .collect()
    }

    /// Ends task `id` in `state` with its report and the objects it wrote.
    fn finish_task(&self, id: &str, state: &str, (report, outputs): (Option<Value>, &[&str])) {
        self.with(|group| {
            let task = group.transfers.get_mut(id).unwrap();
            task.state = state.into();
            task.report = report.map(|report| report.to_string());
            task.outputs = outputs.iter().map(|path| path.to_string()).collect();
            for path in outputs {
                let version = Version {
                    id: format!("{id}-out"),
                    content: b"bam".to_vec(),
                    marked: false,
                };
                group
                    .objects
                    .entry(path.to_string())
                    .or_default()
                    .push(version);
            }
        });
    }

    /// Ends job `id` in `state` with an upload's `reply`; a download that succeeded wrote its
    /// target as a new version named by the job.
    fn finish(&self, id: &str, state: &str, reply: Option<(u16, Value)>) {
        self.with(|group| {
            let transfer = group.transfers.get_mut(id).unwrap();
            transfer.state = state.into();
            transfer.reply = reply.map(|(status, body)| (status, body.to_string().into_bytes()));
            if transfer.kind == "download" && state == "succeeded" {
                let version = Version {
                    id: id.into(),
                    content: b"@r1".to_vec(),
                    marked: false,
                };
                let path = transfer.path.clone();
                group.objects.entry(path).or_default().push(version);
            }
        });
    }

    fn value(&self, key: &str) -> Option<Value> {
        let value = self.with(|state| state.values.get(key).cloned());
        value.map(|(_, value)| serde_json::from_slice(&value).unwrap())
    }

    fn stored(&self, id: &str) -> Result<Stored, HostError> {
        let stored = self.with(|state| state.datasets.get(id).cloned());
        stored.ok_or_else(|| HostError::new(ErrorKind::NotFound, format!("no dataset {id}")))
    }

    /// Runs `change` on dataset `id` at revision `expected`, as a write does.
    fn write(
        &self,
        id: &str,
        expected: &str,
        change: impl FnOnce(&mut Stored),
    ) -> Result<String, HostError> {
        let mut state = self.0.lock().unwrap();
        if state.read_only.contains(id) {
            let message = format!("the install may not write datasets/{id}");
            return Err(HostError::new(ErrorKind::Denied, message));
        }
        let missing = || HostError::new(ErrorKind::NotFound, format!("no dataset {id}"));
        let stored = state.datasets.get_mut(id).ok_or_else(missing)?;
        if stored.revision.to_string() != expected {
            return Err(HostError::new(ErrorKind::Conflict, "changed meanwhile"));
        }
        change(stored);
        stored.revision += 1;
        Ok(stored.revision.to_string())
    }

    fn version(&self, path: &str, version: Option<&str>) -> Result<(String, Version), HostError> {
        let versions = self
            .with(|state| state.objects.get(path).cloned())
            .unwrap_or_default();
        let found = match version {
            Some(id) => versions.into_iter().find(|kept| kept.id == id),
            None => versions.into_iter().last(),
        };
        let missing = || HostError::new(ErrorKind::NotFound, format!("no object at {path}"));
        Ok((path.to_string(), found.ok_or_else(missing)?))
    }
}

fn info((path, version): (String, Version)) -> ObjectInfo {
    ObjectInfo {
        path,
        size: version.content.len() as u64,
        version: version.id,
        marked: version.marked,
    }
}

/// The items after `cursor`, one page of them, and the cursor of the next page.
fn paged<T: Clone>(items: &[T], cursor: Option<String>) -> (Vec<T>, Option<String>) {
    let start: usize = cursor.map_or(0, |cursor| cursor.parse().unwrap());
    let next = start + PAGE;
    let page = items.iter().skip(start).take(PAGE).cloned().collect();
    (page, (next < items.len()).then(|| next.to_string()))
}

/// An entity id as the node stores it, by the rule of `normalize_entity_id` in
/// `domain/ops-work/src/metadata/handle/entity_convert.rs`: a relative id gets a leading `./`.
fn entity_id(id: &str) -> String {
    let kept = ["./", "../", "#", "_:"]
        .iter()
        .any(|start| id.starts_with(start));
    let named = id.contains("://") || (id.contains(':') && !id.contains('/'));
    match kept || named || id == "ro-crate-metadata.json" {
        true => id.to_string(),
        false => format!("./{id}"),
    }
}

/// Whether a value is an entity of its own, which the node refuses: an object with JSON-LD keys
/// that is neither a reference nor a value (`property_value_terms`, `entity_convert.rs`).
fn inline_entity(value: &Value) -> bool {
    let Some(object) = value.as_object() else {
        return false;
    };
    let reference = (object.keys()).all(|key| matches!(key.as_str(), "@id" | "@type"));
    let keyed = object.keys().any(|key| key.starts_with('@'));
    keyed && !(reference && object.contains_key("@id")) && !object.contains_key("@value")
}

/// The dataset as the node's export answers it: a field with one value reads as that value.
fn document(id: &str, stored: &Stored, whole: bool) -> Document {
    let mut entity = stored.entity.clone();
    for value in entity.values_mut() {
        if let Some([single]) = value.as_array().map(Vec::as_slice) {
            *value = single.clone();
        }
    }
    if whole {
        let parts = stored
            .files
            .iter()
            .map(|file| json!({ "@id": file["@id"] }));
        entity.insert("hasPart".into(), parts.collect());
    }
    Document {
        resource: id.into(),
        revision: stored.revision.to_string(),
        json: Value::Object(entity).to_string(),
    }
}

#[async_trait::async_trait]
impl Broker for Group {
    async fn metadata_get(&self, _: &CallContext, resource: &str) -> Result<Document, HostError> {
        Ok(document(resource, &self.stored(resource)?, true))
    }

    async fn metadata_summary(
        &self,
        _: &CallContext,
        resource: &str,
    ) -> Result<Document, HostError> {
        Ok(document(resource, &self.stored(resource)?, false))
    }

    async fn metadata_list(
        &self,
        _: &CallContext,
        cursor: Option<String>,
    ) -> Result<Listing, HostError> {
        let ids: Vec<String> = self.with(|state| state.datasets.keys().cloned().collect());
        let (resources, cursor) = paged(&ids, cursor);
        Ok(Listing { resources, cursor })
    }

    async fn metadata_files(
        &self,
        _: &CallContext,
        resource: &str,
        cursor: Option<String>,
    ) -> Result<FilePage, HostError> {
        let files: Vec<String> = (self.stored(resource)?.files.iter())
            .map(Value::to_string)
            .collect();
        let (files, cursor) = paged(&files, cursor);
        Ok(FilePage { files, cursor })
    }

    async fn metadata_patch(
        &self,
        _: &CallContext,
        patch: MetadataPatch,
    ) -> Result<String, HostError> {
        let changes: Value = serde_json::from_str(&patch.patch).unwrap();
        let values = changes
            .as_object()
            .into_iter()
            .flat_map(|fields| fields.values());
        let mut entries =
            values.flat_map(|value| value.as_array().cloned().unwrap_or(vec![value.clone()]));
        if entries.any(|entry| inline_entity(&entry)) {
            let message = "a dataset names other entities only by @id";
            return Err(HostError::new(ErrorKind::Invalid, message));
        }
        self.write(&patch.resource, &patch.expected, |stored| {
            let mut entity = Value::Object(std::mem::take(&mut stored.entity));
            merge_into(&mut entity, changes);
            stored.entity = entity.as_object().cloned().unwrap_or_default();
        })
    }

    async fn metadata_put_file(
        &self,
        _: &CallContext,
        change: FileChange,
    ) -> Result<String, HostError> {
        let mut file: Value = serde_json::from_str(&change.file).unwrap();
        file["@id"] = entity_id(file["@id"].as_str().unwrap_or_default()).into();
        self.write(&change.resource, &change.expected, |stored| {
            stored.files.retain(|kept| kept["@id"] != file["@id"]);
            stored.files.push(file);
        })
    }

    async fn metadata_remove_file(
        &self,
        _: &CallContext,
        change: FileChange,
    ) -> Result<String, HostError> {
        self.write(&change.resource, &change.expected, |stored| {
            stored
                .files
                .retain(|kept| kept["@id"] != change.file.as_str());
        })
    }

    /// The path names the dataset, so a repeat answers the stored one. A new dataset needs a
    /// name, a description and one publication date, as Craqle's import check requires.
    async fn metadata_create(
        &self,
        _: &CallContext,
        create: MetadataCreate,
    ) -> Result<Created, HostError> {
        let dataset: Value = serde_json::from_str(&create.dataset).unwrap();
        for field in ["name", "description", "datePublished"] {
            if !dataset[field].is_string() {
                let message = format!("missing required property `schema:{field}`");
                return Err(HostError::new(ErrorKind::Invalid, message));
            }
        }
        let id = format!("D-{}", create.path);
        if self.stored(&id).is_err() {
            self.dataset(&id, serde_json::from_str(&create.dataset).unwrap());
        }
        let revision = self.stored(&id)?.revision.to_string();
        Ok(Created {
            resource: id,
            revision,
        })
    }

    async fn objects_info(
        &self,
        _: &CallContext,
        path: &str,
        version: Option<String>,
    ) -> Result<ObjectInfo, HostError> {
        Ok(info(self.version(path, version.as_deref())?))
    }

    async fn objects_list(
        &self,
        _: &CallContext,
        prefix: &str,
        cursor: Option<String>,
    ) -> Result<ObjectPage, HostError> {
        let paths: Vec<String> = self.with(|state| state.objects.keys().cloned().collect());
        let below = paths.iter().filter(|path| path.starts_with(prefix));
        let infos: Vec<ObjectInfo> = below
            .map(|path| info(self.version(path, None).unwrap()))
            .collect();
        let (objects, cursor) = paged(&infos, cursor);
        Ok(ObjectPage { objects, cursor })
    }

    async fn objects_read(
        &self,
        _: &CallContext,
        path: &str,
        version: Option<String>,
    ) -> Result<Vec<u8>, HostError> {
        let (_, version) = self.version(path, version.as_deref())?;
        if version.marked {
            return Err(HostError::new(
                ErrorKind::Denied,
                "written by a job with a secret",
            ));
        }
        Ok(version.content)
    }

    async fn connection_send(
        &self,
        _: &CallContext,
        request: SendRequest,
    ) -> Result<Response, HostError> {
        let key = (request.connection.clone(), request.path.clone());
        let reply = self.with(|state| {
            state.sent.push(request);
            state.replies.get(&key).cloned()
        });
        let (status, body) = reply.unwrap_or((404, b"not found".to_vec()));
        let headers = vec![Field {
            name: "content-type".into(),
            value: "application/json".into(),
        }];
        Ok(Response {
            status,
            headers,
            body,
        })
    }

    /// A rerun of the same run reaches the same call ordinal, so it gets the same job back. The
    /// copy writes its target at once, a new version named by the job, as an upload does.
    async fn jobs_copy(&self, cx: &CallContext, copy: JobCopy) -> Result<String, HostError> {
        let (_, source) = self.version(&copy.source, copy.version.as_deref())?;
        Ok(self.with(|state| {
            let id = state.job_id(cx, &copy.intent);
            if state.copies.insert(id.clone(), copy.clone()).is_none() {
                let target = Version {
                    id: id.clone(),
                    ..source
                };
                state.objects.entry(copy.target).or_default().push(target);
            }
            id
        }))
    }

    /// The download writes its target only once the test finishes it.
    async fn jobs_download(
        &self,
        cx: &CallContext,
        download: JobDownload,
    ) -> Result<String, HostError> {
        let sums: Vec<String> = (download.checksums.iter())
            .map(|sum| format!("{}={}", sum.name, sum.value))
            .collect();
        let limit = download.size_limit.map(|bytes| bytes.to_string());
        let call = format!(
            "download {} {} to {} limit {} {}",
            download.service,
            download.path,
            download.target,
            limit.as_deref().unwrap_or("-"),
            sums.join(",")
        );
        Ok(self.with(|state| {
            state.transfer(cx, &download.intent, call, ("download", download.target))
        }))
    }

    async fn jobs_start_task(&self, cx: &CallContext, task: JobTask) -> Result<String, HostError> {
        let pairs = |fields: &[Field]| -> Vec<String> {
            (fields.iter())
                .map(|field| format!("{}={}", field.name, field.value))
                .collect()
        };
        let inputs: Vec<String> = (task.inputs.iter())
            .map(|(path, source, _)| format!("{path}={source}"))
            .collect();
        let files: Vec<String> = (task.files.iter())
            .map(|(path, content)| format!("{path}={}", String::from_utf8_lossy(content)))
            .collect();
        let call = format!(
            "task {} {} {} {} {}",
            task.task,
            pairs(&task.parameters).join(","),
            inputs.join(","),
            files.join(","),
            pairs(&task.outputs).join(",")
        );
        Ok(self.with(|state| state.transfer(cx, &task.intent, call, ("task", String::new()))))
    }

    async fn jobs_outputs(
        &self,
        _: &CallContext,
        id: &str,
        cursor: Option<String>,
    ) -> Result<ObjectPage, HostError> {
        let outputs = self.with(|state| state.transfers.get(id).map(|task| task.outputs.clone()));
        let outputs =
            outputs.ok_or_else(|| HostError::new(ErrorKind::NotFound, format!("no job {id}")))?;
        let infos: Vec<ObjectInfo> = (outputs.iter())
            .map(|path| info(self.version(path, None).unwrap()))
            .collect();
        let (objects, cursor) = paged(&infos, cursor);
        Ok(ObjectPage { objects, cursor })
    }

    /// As on the node, a source the install may not send is not found.
    async fn jobs_upload(&self, cx: &CallContext, upload: JobUpload) -> Result<String, HostError> {
        let (_, source) = self.version(&upload.source, upload.version.as_deref())?;
        if source.marked {
            let missing = format!("no object at {}", upload.source);
            return Err(HostError::new(ErrorKind::NotFound, missing));
        }
        let call = format!(
            "upload {} {:?} {} from {} {}",
            upload.service, upload.method, upload.path, upload.source, source.id
        );
        Ok(self.with(|state| state.transfer(cx, &upload.intent, call, ("upload", upload.source))))
    }

    async fn jobs_get(&self, _: &CallContext, id: &str) -> Result<JobStatus, HostError> {
        let transfer = self.with(|state| state.transfers.get(id).cloned());
        if let Some(transfer) = transfer {
            let (status, body) = transfer.reply.unzip();
            let headers = vec![Field {
                name: "content-type".into(),
                value: "application/json".into(),
            }];
            return Ok(JobStatus {
                id: id.into(),
                kind: transfer.kind.into(),
                path: transfer.path,
                state: transfer.state,
                message: None,
                bytes: None,
                version: None,
                reply_headers: status.map(|_| headers).unwrap_or_default(),
                reply_status: status,
                reply_body: body,
                exit_code: (transfer.kind == "task").then_some(0),
                report: transfer.report,
            });
        }
        let copy = self.with(|state| state.copies.get(id).cloned());
        let copy =
            copy.ok_or_else(|| HostError::new(ErrorKind::NotFound, format!("no job {id}")))?;
        Ok(JobStatus {
            id: id.into(),
            kind: "copy".into(),
            path: copy.target,
            state: "succeeded".into(),
            message: None,
            bytes: None,
            version: None,
            reply_status: None,
            reply_headers: Vec::new(),
            reply_body: None,
            exit_code: None,
            report: None,
        })
    }

    async fn state_get(&self, _: &CallContext, key: &str) -> Result<Option<Entry>, HostError> {
        let entry = self.with(|state| state.values.get(key).cloned());
        Ok(entry.map(|(version, value)| Entry { version, value }))
    }

    async fn state_put(&self, _: &CallContext, put: StatePut) -> Result<u64, HostError> {
        self.with(|state| {
            if state.values.get(&put.key).map(|(version, _)| *version) != put.expected {
                return Err(HostError::new(ErrorKind::Conflict, "changed meanwhile"));
            }
            state.versions += 1;
            state.values.insert(put.key, (state.versions, put.value));
            Ok(state.versions)
        })
    }

    async fn state_remove(&self, _: &CallContext, remove: StateRemove) -> Result<(), HostError> {
        self.with(|state| match state.values.get(&remove.key) {
            Some((version, _)) if *version == remove.expected => {
                state.values.remove(&remove.key);
                Ok(())
            }
            _ => Err(HostError::new(ErrorKind::Conflict, "changed meanwhile")),
        })
    }

    async fn abandoned(&self, _: &CallContext, _: &Intent) {}

    async fn log(&self, _: &CallContext, level: &str, message: &str) {
        self.with(|state| state.lines.push(format!("{level} {message}")));
    }
}

/// A built example, compiled once for all its cases, with what its manifest asks for granted.
struct Example {
    runtime: Runtime,
    compiled: Arc<Compiled>,
    permissions: BTreeSet<Permission>,
    connections: BTreeSet<String>,
}

/// Builds `plugins/examples/<name>`, or reads an earlier build of the same inputs; a missing
/// toolchain fails the test.
async fn example(name: &str) -> Example {
    let project = example_folder(name);
    let (language, program) = match project {
        _ if project.join("Cargo.toml").is_file() => ("rust", "cargo"),
        _ if project.join("plugin.js").is_file() => ("javascript", "npx"),
        _ => ("python", "uv"),
    };
    require(language, program);
    let config = RuntimeConfig {
        max_artifact: 64 << 20,
        ceiling: limits(),
        ..RuntimeConfig::default()
    };
    let runtime = Runtime::new(config).unwrap();
    let (host, name) = (runtime.clone(), name.to_string());
    let artifact = tokio::task::spawn_blocking(move || build_example(&name, &host))
        .await
        .unwrap();
    // A new build compiled the artifact on this runtime, so then this only reads its cache.
    let compiled = runtime.prepare(artifact).await.unwrap();
    Example {
        runtime,
        permissions: compiled.manifest.requested(),
        connections: compiled.manifest.connections.keys().cloned().collect(),
        compiled,
    }
}

impl Example {
    /// Runs `trigger` with `settings` as a new run; answers its output as JSON, or its failure.
    async fn run(
        &self,
        group: &Arc<Group>,
        settings: Value,
        trigger: Trigger,
    ) -> Result<Value, Failure> {
        let run = group.with(|state| {
            state.runs += 1;
            format!("run-{}", state.runs)
        });
        self.rerun(group, &run, settings, trigger).await
    }

    /// Runs `trigger` as run `run`, again when that run ran before.
    async fn rerun(
        &self,
        group: &Arc<Group>,
        run: &str,
        settings: Value,
        trigger: Trigger,
    ) -> Result<Value, Failure> {
        let call = Invocation {
            run: run.into(),
            install: "install-1".into(),
            group: "group-1".into(),
            settings: settings.to_string(),
            trigger,
            permissions: self.permissions.clone(),
            connections: self.connections.clone(),
            limits: limits(),
            cancel: CancellationToken::new(),
        };
        match self
            .runtime
            .invoke(&self.compiled, call, group.clone())
            .await
        {
            Ok(output) => {
                Ok(output.map_or(Value::Null, |text| serde_json::from_str(&text).unwrap()))
            }
            Err(InvokeError::Guest(failure)) => Err(failure),
            Err(other) => panic!("the run did not end in the plugin: {other:?}"),
        }
    }
}

fn manual(form: Value) -> Trigger {
    Trigger::Manual(form.to_string())
}

/// An event of `kind` about `resource` at `revision`, as the node delivers it.
fn event(kind: &str, resource: &str, revision: &str) -> Trigger {
    Trigger::Event(WatchEvent {
        kind: kind.into(),
        path: format!("/realm/g/group-1/{resource}"),
        resource: resource.into(),
        revision: revision.into(),
    })
}

#[test]
fn merge_cases() {
    // The host's own merge patch is tested against the same cases.
    let cases = include_str!("../../../plugins/sdk/merge_cases.json");
    let cases: Vec<(Value, Value, Value)> = serde_json::from_str(cases).unwrap();
    for (target, patch, merged) in cases {
        let mut result = target.clone();
        merge_into(&mut result, patch.clone());
        assert_eq!(result, merged, "{target} {patch}");
    }
}

/// Posts a new dataset to the catalog and saves the catalog's id on it, then again by hand; an
/// answer without an id or with status 500 fails the run before anything is written.
async fn announce(language: &str) {
    let example = example(&format!("announcer/{language}")).await;
    let settings = json!({ "catalog_url": "https://catalog.example.org" });
    let group = Group::new();
    group.dataset("D1", json!({ "name": "Run 7" }));
    group.reply("catalog", "", 201, json!({ "id": "c-1" }));
    let created = example.run(
        &group,
        settings.clone(),
        event("dataset_created", "D1", "1"),
    );
    created.await.unwrap();
    assert_eq!(
        group.entity("D1")["identifier"],
        json!({ "catalog": "c-1" }),
        "{language}"
    );
    let sent = (
        "catalog".to_string(),
        String::new(),
        json!({ "id": "D1", "title": "Run 7" }),
    );
    assert_eq!(group.sent(), [sent], "{language}");
    group.dataset("D2", json!({ "name": "Run 8" }));
    let by_hand = example.run(&group, settings.clone(), manual(json!({ "dataset": "D2" })));
    by_hand.await.unwrap();
    assert_eq!(
        group.entity("D2")["identifier"]["catalog"],
        "c-1",
        "{language}"
    );
    for (status, answer) in [(201, json!({ "other": 1 })), (500, json!({ "id": "c-2" }))] {
        group.reply("catalog", "", status, answer);
        group.dataset("D3", json!({ "name": "Run 9" }));
        let failed = example.run(
            &group,
            settings.clone(),
            event("dataset_created", "D3", "1"),
        );
        let failure = failed.await.unwrap_err();
        assert_eq!(failure.kind, FailureKind::Permanent, "{language} {status}");
        assert_eq!(
            group.entity("D3"),
            json!({ "name": "Run 9" }),
            "{language} {status}"
        );
    }
}

#[tokio::test]
#[ignore = "builds an example plugin with its language toolchain"]
async fn announcer_python() {
    announce("python").await;
}

#[tokio::test]
#[ignore = "builds an example plugin with its language toolchain"]
async fn announcer_javascript() {
    announce("javascript").await;
}

#[tokio::test]
#[ignore = "builds an example plugin with its language toolchain"]
async fn announcer_rust() {
    announce("rust").await;
}

#[tokio::test]
#[ignore = "builds an example plugin with its language toolchain"]
async fn import_record() {
    // A record becomes a dataset named by its path, so a second import answers the same one.
    let example = example("import-record").await;
    let group = Group::new();
    let meta = json!({ "title": "Gel images", "keywords": ["gel"], "license": { "id": "cc-by-4.0" },
        "publication_date": "2026-01-02", "creators": [{ "name": "Ada" }] });
    group.reply(
        "zenodo",
        "123",
        200,
        json!({ "doi": "10.5281/zenodo.123", "metadata": meta }),
    );
    let form = manual(json!({ "record": " 123 " }));
    let imported = example.run(&group, json!({}), form.clone()).await.unwrap();
    assert_eq!(
        imported,
        json!({ "dataset": "D-zenodo/123", "title": "Gel images" })
    );
    let entity = group.entity("D-zenodo/123");
    assert_eq!(
        entity["identifier"],
        json!({ "doi": "10.5281/zenodo.123", "zenodo": "123" })
    );
    assert_eq!(
        (&entity["author"], &entity["license"]),
        (&json!(["Ada"]), &json!("cc-by-4.0"))
    );
    assert_eq!(
        example.run(&group, json!({}), form).await.unwrap(),
        imported
    );
    let invalid = example
        .run(&group, json!({}), manual(json!({ "record": "x1" })))
        .await;
    assert_eq!(invalid.unwrap_err().kind, FailureKind::InvalidInput);
    let missing = example
        .run(&group, json!({}), manual(json!({ "record": "9" })))
        .await;
    assert_eq!(
        missing.unwrap_err().kind,
        FailureKind::Permanent,
        "the service answered 404"
    );
}

#[tokio::test]
#[ignore = "builds an example plugin with its language toolchain"]
async fn fill_defaults() {
    // Only missing fields are filled; a dataset that has them all makes no write.
    let example = example("fill-defaults").await;
    let settings = json!({ "license": "CC0-1.0", "publisher": "Lab" });
    let group = Group::new();
    group.dataset(
        "D1",
        json!({ "name": "Run 7", "keywords": "Gel, pcr, gel" }),
    );
    let filled = example.run(
        &group,
        settings.clone(),
        event("dataset_created", "D1", "1"),
    );
    assert_eq!(
        filled.await.unwrap(),
        json!({ "changed": ["keywords", "license", "publisher"] })
    );
    let entity = group.entity("D1");
    assert_eq!(
        (&entity["license"], &entity["publisher"]),
        (&json!("CC0-1.0"), &json!("Lab"))
    );
    assert_eq!(entity["keywords"], json!(["gel", "pcr"]));
    let again = example.run(&group, settings, manual(json!({ "dataset": "D1" })));
    assert_eq!(again.await.unwrap(), json!({ "changed": [] }));
}

#[tokio::test]
#[ignore = "builds an example plugin with its language toolchain"]
async fn link_objects() {
    // Every object below the path is linked once, by its `s3://` address, across listing pages.
    let example = example("link-objects").await;
    let group = Group::new();
    group.dataset("D1", json!({ "name": "Run 7" }));
    for (name, content) in [("a.fq", "ACGT"), ("b.fq", "ACGTAC"), ("c.fq", "AC")] {
        group.object(&format!("raw/run-7/{name}"), "v1", content.as_bytes());
    }
    group.object("raw/other.fq", "v1", b"A");
    let form = manual(json!({ "dataset": "D1", "prefix": "raw/run-7/" }));
    let linked = example.run(&group, json!({}), form.clone()).await.unwrap();
    assert_eq!(linked, json!({ "added": 3, "bytes": 12 }));
    let files = group.files("D1");
    let first = json!({ "@id": "./objects/raw/run-7/a.fq", "@type": "File", "name": "a.fq",
        "contentSize": 4, "contentUrl": "s3://raw/run-7/a.fq" });
    assert_eq!((files.len(), &files[0]), (3, &first));
    // A second run finds every file by its stored id, so a description added since stays.
    group.with(|state| {
        state.datasets.get_mut("D1").unwrap().files[0]["description"] = "kept".into()
    });
    let again = example.run(&group, json!({}), form).await.unwrap();
    assert_eq!(again, json!({ "added": 0, "bytes": 12 }));
    assert_eq!(group.files("D1")[0]["description"], "kept");
}

#[tokio::test]
#[ignore = "builds an example plugin with its language toolchain"]
async fn archive_uploads() {
    // The copy is pinned to the uploaded version, also when a newer one came since; a rerun of
    // the run gets the same job, and an upload elsewhere is left alone.
    let example = example("archive-uploads").await;
    let settings = json!({ "incoming": "lab-incoming/", "archive": "lab-archive/" });
    let group = Group::new();
    group.object("lab-incoming/run/a.txt", "v1", b"first");
    group.object("lab-incoming/run/a.txt", "v2", b"second");
    let upload = event("data_uploaded", "lab-incoming/run/a.txt", "v1");
    let copied = example
        .rerun(&group, "run-1", settings.clone(), upload.clone())
        .await;
    let answer = json!({ "job": "job-1", "target": "lab-archive/run/a.txt" });
    assert_eq!(copied.unwrap(), answer);
    let again = example
        .rerun(&group, "run-1", settings.clone(), upload)
        .await;
    assert_eq!(again.unwrap(), answer, "a rerun gets the same job");
    let copies = group.copies();
    let pinned = (
        copies[0].source.as_str(),
        copies[0].version.as_deref(),
        copies.len(),
    );
    assert_eq!(pinned, ("lab-incoming/run/a.txt", Some("v1"), 1));
    group.object("other/b.txt", "v1", b"b");
    let elsewhere = example.run(
        &group,
        settings,
        event("data_uploaded", "other/b.txt", "v1"),
    );
    assert_eq!(elsewhere.await.unwrap(), Value::Null);
    assert_eq!(group.copies().len(), 1);
}

#[tokio::test]
#[ignore = "builds an example plugin with its language toolchain"]
async fn archive_inside() {
    // The node delivers the copy's own upload too, so overlapping paths are refused before
    // anything is copied.
    let example = example("archive-uploads").await;
    let group = Group::new();
    group.object("lab/incoming/run/a.txt", "v1", b"first");
    let upload = event("data_uploaded", "lab/incoming/run/a.txt", "v1");
    for (incoming, archive) in [("lab/", "lab/archive/"), ("lab/incoming/", "lab/")] {
        let settings = json!({ "incoming": incoming, "archive": archive });
        let refused = example.run(&group, settings, upload.clone()).await;
        assert_eq!(
            refused.unwrap_err().kind,
            FailureKind::Permanent,
            "{archive}"
        );
    }
    assert!(group.copies().is_empty());
}

#[tokio::test]
#[ignore = "builds an example plugin with its language toolchain"]
async fn nightly_report() {
    // Datasets without a description are reported once; the next night reports nothing new.
    let example = example("nightly-report").await;
    let settings = json!({ "chat_url": "https://chat.example.org", "channel": "c-9" });
    let group = Group::new();
    group.dataset("D1", json!({ "name": "Run 7" }));
    group.dataset(
        "D2",
        json!({ "name": "Run 8", "description": "Gel images" }),
    );
    group.dataset("D3", json!({}));
    group.reply("chat", "", 201, json!({}));
    let night = Trigger::Timer(1_762_700_000_000);
    let reported = example.run(&group, settings.clone(), night.clone()).await;
    assert_eq!(reported.unwrap(), json!({ "reported": 2 }));
    let message = "Datasets without a description on 2025-11-09: Run 7, D3";
    let sent = json!({ "channel_id": "c-9", "message": message });
    assert_eq!(group.sent(), [("chat".into(), String::new(), sent)]);
    assert_eq!(group.value("reported"), Some(json!(["D1", "D3"])));
    let next = example.run(&group, settings, night).await;
    assert_eq!(next.unwrap(), json!({ "reported": 0 }));
    assert_eq!(group.sent().len(), 1);
}

#[tokio::test]
#[ignore = "builds an example plugin with its language toolchain"]
async fn set_keywords() {
    // Keywords are added once each, or replace the old ones; an empty form is invalid input.
    let example = example("set-keywords").await;
    let group = Group::new();
    group.dataset("D1", json!({ "name": "Run 7", "keywords": ["seq", "pcr"] }));
    let form = |keywords: &str, replace: bool| {
        manual(json!({ "dataset": "D1", "keywords": keywords, "replace": replace }))
    };
    let added = example
        .run(&group, json!({}), form("pcr, gel", false))
        .await;
    let keywords = json!({ "dataset": "D1", "keywords": ["seq", "pcr", "gel"] });
    assert_eq!(added.unwrap(), keywords);
    assert_eq!(group.entity("D1")["keywords"], json!(["seq", "pcr", "gel"]));
    let replaced = example.run(&group, json!({}), form("lab", true)).await;
    assert_eq!(replaced.unwrap()["keywords"], json!(["lab"]));
    let empty = example.run(&group, json!({}), form(" , ", false)).await;
    assert_eq!(empty.unwrap_err().kind, FailureKind::InvalidInput);
}

#[tokio::test]
#[ignore = "builds an example plugin with its language toolchain"]
async fn tag_updates() {
    // A changed dataset gets the keyword once; the change that adds it writes nothing more.
    let example = example("tag-updates").await;
    let settings = json!({ "tag": "changed" });
    let group = Group::new();
    group.dataset("D1", json!({ "name": "Run 7", "keywords": ["seq"] }));
    let updated = example.run(
        &group,
        settings.clone(),
        event("dataset_updated", "D1", "2"),
    );
    assert_eq!(updated.await.unwrap(), json!({ "tagged": "D1" }));
    assert_eq!(group.entity("D1")["keywords"], json!(["seq", "changed"]));
    let again = example.run(&group, settings, event("dataset_updated", "D1", "3"));
    assert_eq!(again.await.unwrap(), Value::Null);
}

#[tokio::test]
#[ignore = "builds an example plugin with its language toolchain"]
async fn link_uploads() {
    // An upload below the path becomes a file of the dataset, named by its `s3://` address.
    let example = example("link-uploads").await;
    let settings = json!({ "dataset": "D1", "prefix": "lab-incoming/" });
    let group = Group::new();
    group.dataset("D1", json!({ "name": "Run 7" }));
    group.object("lab-incoming/gel.png", "v1", b"png");
    group.object("other/x.txt", "v1", b"x");
    let upload = event("data_uploaded", "lab-incoming/gel.png", "v1");
    let linked = example.run(&group, settings.clone(), upload).await.unwrap();
    let file = "s3://lab-incoming/gel.png";
    assert_eq!(linked, json!({ "dataset": "D1", "file": file }));
    let files = group.files("D1");
    assert_eq!(
        (&files[0]["@id"], &files[0]["contentUrl"]),
        (&json!(file), &json!(file))
    );
    let elsewhere = example.run(
        &group,
        settings,
        event("data_uploaded", "other/x.txt", "v1"),
    );
    assert_eq!(elsewhere.await.unwrap(), Value::Null);
    assert_eq!(group.files("D1").len(), 1);
}

#[tokio::test]
#[ignore = "builds an example plugin with its language toolchain"]
async fn upload_counter() {
    // Each bucket keeps its own count across runs.
    let example = example("upload-counter").await;
    let group = Group::new();
    for (path, content) in [("raw/a", "ab"), ("raw/b", "abc"), ("other/c", "a")] {
        group.object(path, "v1", content.as_bytes());
        example
            .run(&group, json!({}), event("data_uploaded", path, "v1"))
            .await
            .unwrap();
    }
    assert_eq!(
        group.value("bucket/raw"),
        Some(json!({ "uploads": 2, "bytes": 5 }))
    );
    assert_eq!(
        group.value("bucket/other"),
        Some(json!({ "uploads": 1, "bytes": 1 }))
    );
}

#[tokio::test]
#[ignore = "builds an example plugin with its language toolchain"]
async fn object_report() {
    // The report reads every page of the listing; an empty path reports no objects.
    let example = example("object-report").await;
    let group = Group::new();
    for (name, content) in [("a.fq", "ACGT"), ("b.fq", "ACGTACGT"), ("c.fq", "AC")] {
        group.object(&format!("raw/run-7/{name}"), "v1", content.as_bytes());
    }
    let report = example.run(&group, json!({}), manual(json!({ "prefix": "raw/run-7/" })));
    let answer = json!({ "objects": 3, "bytes": 14, "largest": "raw/run-7/b.fq" });
    assert_eq!(report.await.unwrap(), answer);
    let empty = example.run(&group, json!({}), manual(json!({ "prefix": "none/" })));
    assert_eq!(
        empty.await.unwrap(),
        json!({ "objects": 0, "bytes": 0, "largest": null })
    );
}

/// A verified webhook delivery with a JSON body, as the node hands it to the plugin.
fn webhook(delivery: &str, body: Value) -> Trigger {
    Trigger::Webhook(WebhookDelivery {
        delivery_id: Some(delivery.into()),
        request: WebhookRequest {
            method: "POST".into(),
            query: String::new(),
            headers: Vec::new(),
            body: body.to_string().into_bytes(),
        },
    })
}

#[tokio::test]
#[ignore = "builds an example plugin with its language toolchain"]
async fn release_datasets() {
    // A published release becomes a dataset; a repeated delivery answers the same one.
    let example = example("release-datasets").await;
    let group = Group::new();
    let release = json!({ "id": 7, "tag_name": "v1.0", "name": "First", "body": "Notes",
        "html_url": "https://github.com/lab/tool/releases/v1.0",
        "published_at": "2026-01-02T10:00:00Z" });
    let body = json!({ "action": "published", "release": release,
        "repository": { "full_name": "lab/tool" } });
    let created = example
        .run(&group, json!({}), webhook("d-1", body.clone()))
        .await;
    let answer = json!({ "dataset": "D-releases/lab/tool/v1.0", "delivery": "d-1" });
    assert_eq!(created.unwrap(), answer);
    let entity = group.entity("D-releases/lab/tool/v1.0");
    assert_eq!(
        (&entity["name"], &entity["identifier"]),
        (&json!("First"), &json!({ "github_release": "7" }))
    );
    assert_eq!(entity["datePublished"], "2026-01-02T10:00:00Z");
    let again = example.run(&group, json!({}), webhook("d-1", body)).await;
    assert_eq!(again.unwrap()["dataset"], "D-releases/lab/tool/v1.0");
    let other = example.run(
        &group,
        json!({}),
        webhook("d-2", json!({ "action": "created" })),
    );
    assert_eq!(other.await.unwrap(), Value::Null);
}

#[tokio::test]
#[ignore = "builds an example plugin with its language toolchain"]
async fn fill_license() {
    // A dataset outside the install's write scope answers `NotAllowed` and is skipped.
    let example = example("fill-license").await;
    let group = Group::new();
    group.dataset("D1", json!({ "name": "Run 7" }));
    group.dataset("D2", json!({ "name": "Run 8", "license": "CC0-1.0" }));
    group.dataset("D3", json!({ "name": "Run 9" }));
    group.read_only("D3");
    let filled = example.run(&group, json!({ "license": "CC-BY-4.0" }), manual(json!({})));
    assert_eq!(
        filled.await.unwrap(),
        json!({ "filled": ["D1"], "skipped": ["D3"] })
    );
    assert_eq!(group.entity("D1")["license"], "CC-BY-4.0");
    assert_eq!(group.entity("D3"), json!({ "name": "Run 9" }));
}

#[tokio::test]
#[ignore = "builds an example plugin with its language toolchain"]
async fn orcid_names() {
    // The author is added as a reference to the ORCID iD, next to the one already there, and
    // once only; the name from the public record is the run's answer.
    let example = example("orcid-names").await;
    let group = Group::new();
    let before = json!({ "@id": "https://orcid.org/0000-0001-5109-3700" });
    group.dataset("D1", json!({ "name": "Run 7", "author": [before] }));
    let id = "0000-0002-1825-0097";
    let name =
        json!({ "given-names": { "value": "Josiah" }, "family-name": { "value": "Carberry" } });
    group.reply(
        "orcid",
        &format!("{id}/person"),
        200,
        json!({ "name": name }),
    );
    let form = manual(json!({ "dataset": "D1", "orcid": format!("https://orcid.org/{id}") }));
    let added = example.run(&group, json!({}), form.clone()).await.unwrap();
    assert_eq!(
        added,
        json!({ "dataset": "D1", "author": "Josiah Carberry" })
    );
    let author = json!([before, { "@id": format!("https://orcid.org/{id}") }]);
    assert_eq!(group.entity("D1")["author"], author);
    example.run(&group, json!({}), form).await.unwrap();
    assert_eq!(group.entity("D1")["author"], author);
}

#[tokio::test]
#[ignore = "builds an example plugin with its language toolchain"]
async fn sync_alerts() {
    // The first failure after a success is sent; a post the chat refused is tried again at the
    // next failure, and a completed sync starts again.
    let example = example("sync-alerts").await;
    let settings = json!({ "chat_url": "https://chat.example.org" });
    let group = Group::new();
    let sync = |kind: &str, job: &str| {
        Trigger::Event(WatchEvent {
            kind: kind.into(),
            path: "raw/run-7/".into(),
            resource: "rel-1".into(),
            revision: job.into(),
        })
    };
    group.reply("chat", "", 500, json!({}));
    let refused = example
        .run(&group, settings.clone(), sync("sync_failed", "j1"))
        .await;
    assert_eq!(refused.unwrap_err().kind, FailureKind::Permanent);
    group.reply("chat", "", 201, json!({}));
    let mut counts = Vec::new();
    for (kind, job) in [
        ("sync_failed", "j2"),
        ("sync_failed", "j3"),
        ("sync_completed", "j4"),
        ("sync_failed", "j5"),
    ] {
        let answer = example
            .run(&group, settings.clone(), sync(kind, job))
            .await
            .unwrap();
        counts.push(answer["failures"].clone());
    }
    assert_eq!(counts, [json!(2), json!(3), json!(0), json!(1)]);
    let texts: Vec<Value> = group
        .sent()
        .into_iter()
        .map(|(_, _, body)| body["text"].clone())
        .collect();
    let text = |job: &str| json!(format!("The sync of raw/run-7/ failed (job {job})"));
    assert_eq!(texts, [text("j1"), text("j2"), text("j5")]);
}

#[tokio::test]
#[ignore = "builds an example plugin with its language toolchain"]
async fn fetch_reads() {
    // Each file of the run starts one bounded, checked download; a finished download is linked to
    // the dataset, a failed one only logged, and each mapping is used once.
    let example = example("fetch-reads").await;
    let settings = json!({ "bucket": "raw" });
    let group = Group::new();
    group.dataset("D1", json!({ "name": "Run 7" }));
    let file = |n: u8| format!("ftp.sra.ebi.ac.uk/vol1/fastq/SRR000/SRR000001/SRR000001_{n}.fq");
    let row = json!({
        "fastq_ftp": format!("{};{}", file(1), file(2)),
        "fastq_bytes": "100;200",
        "fastq_md5": "aa;bb",
    });
    group.reply("ena", "filereport", 200, json!([row]));
    let form = |run: &str| manual(json!({ "dataset": "D1", "run": run }));
    let wrong = example.run(&group, settings.clone(), form("run 1")).await;
    assert_eq!(wrong.unwrap_err().kind, FailureKind::InvalidInput);
    let started = example
        .run(&group, settings.clone(), form("SRR000001"))
        .await;
    assert_eq!(started.unwrap(), json!({ "files": 2 }));
    let call = |n: u8, limit: u16, md5: &str| {
        let path = format!("fastq/SRR000/SRR000001/SRR000001_{n}.fq");
        let target = format!("raw/SRR000001/SRR000001_{n}.fq");
        format!("download ena_files {path} to {target} limit {limit} md5={md5}")
    };
    assert_eq!(group.transfers(), [call(1, 100, "aa"), call(2, 200, "bb")]);
    group.finish("job-1", "succeeded", None);
    group.finish("job-2", "failed", None);
    for job in ["job-1", "job-2", "job-1"] {
        let finished = event("job_finished", job, "");
        let answer = example.run(&group, settings.clone(), finished).await;
        assert_eq!(answer.unwrap(), Value::Null, "{job}");
    }
    let files = group.files("D1");
    let linked = (files.len(), &files[0]["@id"], &files[0]["contentUrl"]);
    let url = json!("s3://raw/SRR000001/SRR000001_1.fq");
    assert_eq!(linked, (1, &json!("./reads/SRR000001_1.fq"), &url));
    let lines = group.with(|state| state.lines.clone());
    assert!(
        lines
            .iter()
            .any(|line| line.contains("SRR000001_2.fq was not fetched"))
    );
    assert_eq!(
        (group.value("job/job-1"), group.value("job/job-2")),
        (None, None)
    );
}

#[tokio::test]
#[ignore = "builds an example plugin with its language toolchain"]
async fn zenodo_deposit() {
    // The current version goes to a new draft, and Zenodo's answer is recorded on the dataset
    // once the upload ended; a failed upload fails the run and keeps its mapping.
    let example = example("zenodo-deposit").await;
    let group = Group::new();
    group.dataset("D1", json!({ "name": "Run 7", "description": "Reads" }));
    group.object("raw/run-7/r1.fq", "v1", b"@r1");
    group.object("raw/run-7/r1.fq", "v2", b"@r1 again");
    let bucket = "https://zenodo.org/api/files/b-1";
    let draft = json!({ "id": 42, "links": { "bucket": bucket } });
    group.reply("zenodo", "deposit/depositions", 201, draft);
    let form = manual(json!({ "dataset": "D1", "file": "raw/run-7/r1.fq" }));
    let started = example.run(&group, json!({}), form.clone()).await;
    assert_eq!(started.unwrap(), json!({ "draft": 42, "job": "job-1" }));
    assert_eq!(group.sent()[0].2["metadata"]["title"], "Run 7");
    let upload = "upload zenodo Method::Put files/b-1/r1.fq from raw/run-7/r1.fq v2";
    assert_eq!(group.transfers(), [upload]);
    group.finish(
        "job-1",
        "succeeded",
        Some((201, json!({ "checksum": "md5:1" }))),
    );
    let recorded = example
        .run(&group, json!({}), event("job_finished", "job-1", ""))
        .await;
    assert_eq!(recorded.unwrap(), Value::Null);
    let entity = group.entity("D1");
    let saved = (
        &entity["identifier"]["zenodo_draft"],
        &entity["zenodoChecksum"],
    );
    assert_eq!(saved, (&json!("42"), &json!("md5:1")));
    assert_eq!(group.value("job/job-1"), None);
    example.run(&group, json!({}), form).await.unwrap();
    group.finish("job-2", "failed", None);
    let failed = example
        .run(&group, json!({}), event("job_finished", "job-2", ""))
        .await;
    assert_eq!(failed.unwrap_err().kind, FailureKind::Permanent);
    assert!(group.value("job/job-2").is_some(), "the mapping stays");
    group.object("raw/run-7/m.fq", "v1", b"@m");
    group.with(|state| state.objects.get_mut("raw/run-7/m.fq").unwrap()[0].marked = true);
    let marked = manual(json!({ "dataset": "D1", "file": "raw/run-7/m.fq" }));
    assert!(example.run(&group, json!({}), marked).await.is_err());
    assert_eq!(group.transfers().len(), 2, "a marked version is not sent");
}

#[tokio::test]
#[ignore = "builds an example plugin with its language toolchain"]
async fn map_reads() {
    // The reads below a bucket path and a sample sheet go to one task; its outputs are linked to
    // the dataset and its report's numbers recorded, or left out without a report.
    let example = example("map-reads").await;
    let settings = json!({ "results": "results" });
    let group = Group::new();
    group.dataset("D1", json!({ "name": "Run 7" }));
    group.object("raw/run-7/a.fastq.gz", "v1", b"@a");
    group.object("raw/run-7/notes.txt", "v1", b"notes");
    let form = |reference: &str| {
        manual(json!({ "dataset": "D1", "reads": "raw/run-7/", "reference": reference }))
    };
    let wrong = example.run(&group, settings.clone(), form("hg38")).await;
    assert_eq!(wrong.unwrap_err().kind, FailureKind::InvalidInput);
    let started = example
        .run(&group, settings.clone(), form("GCF_000005845.2"))
        .await;
    assert_eq!(started.unwrap(), json!({ "job": "job-1", "reads": 1 }));
    let results = "results/D1/GCF_000005845.2/";
    let task = format!(
        "task map reference=GCF_000005845.2 /in/reads/=raw/run-7/ \
         /in/samples.tsv=a.fastq.gz\tRun 7\n /out/results/={results}"
    );
    assert_eq!(group.transfers(), [task]);
    let output = format!("{results}a.bam");
    let report = json!({ "reads": 1000, "mapped_percent": 97.5 });
    group.finish_task("job-1", "succeeded", (Some(report), &[output.as_str()]));
    let recorded = example
        .run(&group, settings.clone(), event("job_finished", "job-1", ""))
        .await;
    assert_eq!(recorded.unwrap(), Value::Null);
    let entity = group.entity("D1");
    let mapping = json!({ "reference": "GCF_000005845.2", "reads": 1000, "mappedPercent": 97.5 });
    assert_eq!(entity["mapping"], mapping);
    let files = group.files("D1");
    assert_eq!(files[0]["contentUrl"], json!(format!("s3://{output}")));
    assert_eq!(group.value("job/job-1"), None);
    // Without a report the task is still recorded, with a warning.
    let again = example
        .run(&group, settings.clone(), form("GCF_000001405.40"))
        .await;
    assert_eq!(again.unwrap()["job"], "job-2");
    group.finish_task("job-2", "succeeded", (None, &[]));
    let recorded = example
        .run(&group, settings, event("job_finished", "job-2", ""))
        .await;
    assert_eq!(recorded.unwrap(), Value::Null);
    assert_eq!(
        group.entity("D1")["mapping"],
        json!({ "reference": "GCF_000001405.40" })
    );
    let lines = group.with(|state| state.lines.clone());
    assert!(
        lines
            .iter()
            .any(|line| line.contains("report was left out"))
    );
}
