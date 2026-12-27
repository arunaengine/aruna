//! Writes the RO-Crate document that records a finished execution job.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::{BTreeMap, BTreeSet, VecDeque};

use crate::rfc3339;
use aruna_core::errors::AuthorizationError;
use aruna_core::id::NodeId;
use aruna_core::metadata::CRATE_PROFILE_IRI;
use aruna_core::rows::{outside_answer, outside_call};
use aruna_core::structs::execution::job::identity::{JobId, JobState};
use aruna_core::structs::execution::job::input::{
    CapturedInput, ExecutionSpec, InputContent, InputSource, JobPayload,
};
use aruna_core::structs::execution::job::launch::{LaunchRecord, LocalCrate};
use aruna_core::structs::execution::job::local::{
    JobError, JobRecord, JobResultPayload, RunCrateStatus, RunLink,
};
use aruna_core::structs::execution::notification_watch::{
    WatchEvent, schedule_watch_drain, watch_event_entry,
};
use aruna_core::structs::identity::auth::{Actor, AuthContext, Permission};
use aruna_core::structs::identity::realm::RealmId;
use aruna_core::structs::storage::blob::key_content_type;
use aruna_core::structs::storage::data::identity::{
    CONTENT_URL, DataEntity, ObjectLocation, content_id, parse_hash,
};
use aruna_core::structs::storage::metadata_registry::MetadataRegistryRecord;
use aruna_core::structs::storage::replication::VersionedObjectArn;
use aruna_core::structs::synced_folder::ORIGIN_DEVICE_TAG;
use aruna_core::structured_id::{MetaResourceId, StructuredId};
use percent_encoding::{NON_ALPHANUMERIC, utf8_percent_encode};

use aruna_core::structs::storage::release::{RELEASE_INCOMPLETE, RELEASE_MEMBERSHIP};
use serde_json::json;
use ulid::Ulid;

use super::super::records::pages::ServingNode;
use super::super::store::mutation_error::JobMutationError;
use super::super::store::row_calls::{
    put_crate_outcome, put_crate_status, put_local_crate, read_crate_status, read_job_record,
    read_launch_record, read_run_link,
};
use aruna_core::calls::{IoCall, IoResult, Next};
use aruna_core::errors::StorageReadError;
use aruna_core::jobs::JobRunOutcome;
use aruna_core::metadata::AuthToken;
use aruna_core::metadata::api::CreateDocumentPayload;
use aruna_core::operation::{Operation, TransactionMode};
use aruna_core::replication_protocol::{LocationSummary, LocationSummaryRequest};
use aruna_core::structs::identity::realm::RealmConfigDocument;
use aruna_ops_data::metadata::api::find_record::FindRecordOperation;
use aruna_ops_data::metadata::create_document::{
    CreateDocumentConfig, CreateDocumentError, CreateDocumentOperation, CreateDocumentResult,
};
use aruna_ops_data::metadata::create_entry::DocumentMintOperation;
use aruna_ops_data::metadata::forward::route_create::RouteCreateOperation;
use aruna_ops_data::metadata::forward::write::MetadataWriteError;
use aruna_ops_data::replication::locations::LocationSummaryError;
use aruna_ops_data::replication::locations::remote::RemoteLocationOperation;
use aruna_ops_data::s3::object::head::{
    HeadObjectError, HeadObjectInput, HeadObjectOperation, HeadObjectResult,
};
use aruna_ops_identity::auth::check_permissions::{
    CheckPermissionsConfig, CheckPermissionsOperation,
};
use aruna_ops_identity::document_repository::{GetConfigError, GetConfigOperation};
use aruna_ops_identity::realm::mutate_placement::node_kind;
use tracing::warn;

/// Process Run Crate profile identifiers (0.5).
const CRATE_CONTEXT: &str = "https://w3id.org/ro/crate/1.2/context";
const WORKFLOW_RUN_CONTEXT: &str = "https://w3id.org/ro/terms/workflow-run/context";
const CRATE_PROFILE: &str = "https://w3id.org/ro/crate/1.2";
const TERMS: &str = "https://w3id.org/aruna/terms/";
const WORKSPACE_PROPERTY: &str = "https://w3id.org/aruna/terms/workspace-bucket";
const LINK_PROPERTY: &str = "https://w3id.org/aruna/terms/link";

/// How a run-crate job ended.
#[derive(Debug, PartialEq)]
pub enum CrateRun {
    /// The outcome is on record, under this resource name.
    Recorded(String),
    /// A dependency is not there yet; the job runs again without spending an attempt.
    NotReady(JobError),
}

/// Runs the follow-on run-crate obligation of a finished execution job. A failure records a
/// durable status and never fails the parent; this job succeeds once the outcome is recorded,
/// so it is not retried forever on a permanent error.
#[derive(Debug, PartialEq)]
pub struct WriteCrateOperation {
    for_job: JobId,
    serving: ServingNode,
    step: WriteStep,
}

#[derive(Debug, PartialEq)]
enum WriteStep {
    Status,
    Parent {
        saved_id: Option<Ulid>,
    },
    Config {
        saved_id: Option<Ulid>,
        parent: Box<JobRecord>,
    },
    Launch {
        parent: Box<JobRecord>,
    },
    Local,
    Record,
}

impl Operation for WriteCrateOperation {
    type Output = CrateRun;
    type Error = JobError;

    /// Only the one crate job of a run writes its local crate and first status.
    fn transaction(&self) -> TransactionMode {
        TransactionMode::Separate
    }

    fn first(&mut self) -> WriteNext {
        // A re-driven crate job returns a recorded outcome without recreating it.
        Ok(Next::Call(IoCall::child(read_crate_status(self.for_job))))
    }

    fn next(&mut self, result: IoResult) -> WriteNext {
        const LOCAL_FAILED: &str = "local run crate write failed";
        match std::mem::replace(&mut self.step, WriteStep::Record) {
            WriteStep::Status => {
                let status = result
                    .child::<Option<RunCrateStatus>, JobMutationError>()?
                    .map_err(|error| retry("run crate read status failed", error))?;
                let saved_id = match status {
                    Some(RunCrateStatus::Written { resource }) => return recorded(resource),
                    Some(RunCrateStatus::Pending) | None => None,
                    Some(RunCrateStatus::Minted { document_id }) => Some(document_id),
                    Some(status) => return recorded(status.name()),
                };
                let read = read_job_record(self.for_job);
                self.call(WriteStep::Parent { saved_id }, IoCall::child(read))
            }
            WriteStep::Parent { saved_id } => {
                let parent = result
                    .child::<Option<JobRecord>, JobMutationError>()?
                    .map_err(|error| retry("run crate read parent failed", error))?;
                // A parent pruned before the crate ran leaves nothing to write.
                let Some(parent) = parent else {
                    return recorded("parent-gone");
                };
                if execution_spec(&parent).is_none() {
                    return recorded("not-execution");
                }
                // Without a net handle nothing can be forwarded; the write fails retryably.
                let Some((_, realm_id)) = self.serving else {
                    return self.record(&parent, saved_id);
                };
                let parent = Box::new(parent);
                let step = WriteStep::Config { saved_id, parent };
                self.call(step, IoCall::child(GetConfigOperation::new(realm_id)))
            }
            WriteStep::Config { saved_id, parent } => {
                let config = result.child::<RealmConfigDocument, GetConfigError>()?;
                self.configured(config, saved_id, parent)
            }
            WriteStep::Launch { parent } => {
                let launch = result
                    .child::<Option<LaunchRecord>, JobMutationError>()?
                    .map_err(|error| retry(LOCAL_FAILED, error))?;
                self.keep_local(&parent, launch)
            }
            WriteStep::Local => {
                result
                    .child::<(), JobMutationError>()?
                    .map_err(|error| retry(LOCAL_FAILED, error))?;
                recorded(RunCrateStatus::Local.name())
            }
            WriteStep::Record => {
                let resource = result.child::<String, JobError>()??;
                recorded(resource)
            }
        }
    }
}

type WriteNext = Result<Next<CrateRun>, JobError>;

impl WriteCrateOperation {
    pub fn new(for_job: JobId, serving: ServingNode) -> Self {
        Self {
            for_job,
            serving,
            step: WriteStep::Status,
        }
    }

    fn call(&mut self, step: WriteStep, call: IoCall) -> WriteNext {
        self.step = step;
        Ok(Next::Call(call))
    }

    fn record(&mut self, parent: &JobRecord, saved_id: Option<Ulid>) -> WriteNext {
        let Some(spec) = execution_spec(parent) else {
            return recorded("not-execution");
        };
        let record = RecordCrateOperation::new(self.for_job, parent, spec, saved_id, self.serving);
        self.call(WriteStep::Record, IoCall::child(record))
    }

    /// A device run stays local: its crate is written when the owner publishes it. A node the
    /// stored realm configuration does not name is undecided, so no crate leaves it yet.
    fn configured(
        &mut self,
        config: Result<RealmConfigDocument, GetConfigError>,
        saved_id: Option<Ulid>,
        parent: Box<JobRecord>,
    ) -> WriteNext {
        let config = match config {
            Ok(config) => config,
            Err(error) => {
                let reason = format!("run crate needs the realm configuration: {error}");
                return Ok(Next::Done(CrateRun::NotReady(JobError::retryable(reason))));
            }
        };
        let node = self.serving.map(|(node, _)| node);
        let Some(kind) = node.and_then(|node| node_kind(&config, node)) else {
            let reason = "the realm configuration does not name this node yet";
            return Ok(Next::Done(CrateRun::NotReady(JobError::retryable(reason))));
        };
        if kind.owner().is_none() {
            return self.record(&parent, saved_id);
        }
        if saved_id.is_some() {
            return recorded(RunCrateStatus::Local.name());
        }
        let launch = read_launch_record(&parent);
        self.call(WriteStep::Launch { parent }, IoCall::child(launch))
    }

    /// Keeps the crate of a device run here with the `Local` status; it names this device's own
    /// versions and leaves the device only through publication.
    fn keep_local(&mut self, parent: &JobRecord, launch: Option<LaunchRecord>) -> WriteNext {
        let Some(spec) = execution_spec(parent) else {
            return recorded("not-execution");
        };
        let realm_id = self
            .serving
            .map_or(parent.created_by.realm_id, |(_, realm_id)| realm_id);
        let jsonld = build_crate_jsonld(
            parent,
            spec,
            (realm_id, None),
            &BTreeMap::new(),
            launch.as_ref(),
        );
        let local = LocalCrate {
            owner: parent.created_by,
            jsonld,
        };
        let put = put_local_crate(parent.job_id, &local);
        self.call(WriteStep::Local, IoCall::child(put))
    }
}

/// Mints, authorizes and writes the crate of one finished execution, then records the outcome.
/// The output names the recorded resource.
#[derive(Debug, PartialEq)]
pub struct RecordCrateOperation {
    for_job: JobId,
    parent: Box<JobRecord>,
    spec: Box<ExecutionSpec>,
    saved_id: Option<Ulid>,
    serving: ServingNode,
    document_id: Ulid,
    inputs: VecDeque<CrateInput>,
    devices: BTreeMap<String, String>,
    /// The version a remote holder is asked about; `None` while a local head runs.
    expect_remote: Option<Ulid>,
    step: RecordStep,
}

/// One input whose provenance the crate records.
#[derive(Debug, PartialEq)]
struct CrateInput {
    dest_key: String,
    bucket: String,
    key: String,
    captured: CapturedInput,
}

#[derive(Debug, PartialEq)]
enum RecordStep {
    Mint,
    PutMinted,
    Registry,
    Allowed,
    Device(String),
    Launch,
    Create,
    Emitted {
        status: RunCrateStatus,
        document_id: Ulid,
    },
    Armed {
        status: RunCrateStatus,
        document_id: Ulid,
    },
    Link {
        status: RunCrateStatus,
        run_crate: Option<Ulid>,
    },
    Outcome(String),
}

impl Operation for RecordCrateOperation {
    type Output = String;
    type Error = JobError;

    /// Only a new watch event is written here.
    fn transaction(&self) -> TransactionMode {
        TransactionMode::Separate
    }

    fn first(&mut self) -> RecordNext {
        let actor = self.actor()?;
        // A re-driven job whose create already committed records it instead of importing again.
        if let Some(document_id) = self.saved_id {
            let read = FindRecordOperation::new(document_id);
            return self.call(RecordStep::Registry, IoCall::child(read));
        }
        let mint = DocumentMintOperation::job(actor, self.spec.group_id, self.document_path());
        self.call(RecordStep::Mint, IoCall::child(mint))
    }

    fn next(&mut self, result: IoResult) -> RecordNext {
        const STATUS_FAILED: &str = "run crate status write failed";
        match std::mem::replace(&mut self.step, RecordStep::Mint) {
            RecordStep::Mint => {
                let id = result
                    .child::<MetaResourceId, CreateDocumentError>()?
                    .map_err(|error| retry("run crate mint document id failed", error))?;
                self.document_id = id.as_ulid();
                // The first minted id is kept before the create, so retries survive policy
                // changes.
                let status = RunCrateStatus::Minted {
                    document_id: self.document_id,
                };
                let put = put_crate_status(self.for_job, &status);
                self.call(RecordStep::PutMinted, IoCall::child(put))
            }
            RecordStep::PutMinted => {
                result
                    .child::<(), JobMutationError>()?
                    .map_err(|error| retry(STATUS_FAILED, error))?;
                self.check()
            }
            RecordStep::Registry => {
                let record = result
                    .child::<Option<MetadataRegistryRecord>, StorageReadError>()?
                    .map_err(|error| retry("run crate registry read failed", error))?;
                match record {
                    Some(record) => {
                        let event_id = record.establishing_event_id;
                        self.written(record, event_id)
                    }
                    None => self.check(),
                }
            }
            RecordStep::Allowed => {
                let denied = match result.child::<bool, AuthorizationError>()? {
                    Ok(allowed) => !allowed,
                    Err(
                        AuthorizationError::InvalidRealmId
                        | AuthorizationError::InvalidGroupId
                        | AuthorizationError::GroupNotFound
                        | AuthorizationError::DocNotFound,
                    ) => true,
                    Err(error) => return Err(retry("run crate authorization failed", error)),
                };
                if denied {
                    let status = RunCrateStatus::Denied {
                        message: "metadata write access denied".to_string(),
                    };
                    return self.finish(status, None);
                }
                self.next_device()
            }
            RecordStep::Device(dest_key) => {
                if let Some(device) = self.device_of(result)? {
                    self.devices.insert(dest_key, device);
                }
                self.next_device()
            }
            RecordStep::Launch => {
                let launch = result
                    .child::<Option<LaunchRecord>, JobMutationError>()?
                    .map_err(|error| retry("run crate launch record read failed", error))?;
                self.create(launch)
            }
            RecordStep::Create => match result
                .child::<CreateDocumentResult, MetadataWriteError>()?
            {
                Ok(created) => self.written(created.record, created.event_id),
                // Transient errors retry. An invalid crate is permanent: it is recorded and
                // the obligation discharged, so it is not retried forever.
                Err(error) if is_transient(&error) => Err(retry("run crate write failed", error)),
                Err(error) => {
                    let status = RunCrateStatus::Failed {
                        message: error.to_string(),
                    };
                    self.finish(status, None)
                }
            },
            RecordStep::Emitted {
                status,
                document_id,
            } => {
                if let Err(error) = outside_answer(result).and_then(IoResult::done) {
                    warn!(job_id = %self.for_job, %error, "Run crate watch event failed");
                    return self.finish(status, Some(document_id));
                }
                let step = RecordStep::Armed {
                    status,
                    document_id,
                };
                self.call(step, IoCall::from(schedule_watch_drain()))
            }
            // The drain also runs on its next arming, so a timer that is not armed only warns.
            RecordStep::Armed {
                status,
                document_id,
            } => {
                if let Err(error) = result.event() {
                    warn!(job_id = %self.for_job, %error, "Run crate watch drain not armed");
                }
                self.finish(status, Some(document_id))
            }
            RecordStep::Link { status, run_crate } => {
                let known = result
                    .child::<Option<RunLink>, JobMutationError>()?
                    .map_err(|error| retry(STATUS_FAILED, error))?;
                self.put_outcome(known, status, run_crate)
            }
            RecordStep::Outcome(resource) => {
                result
                    .child::<(), JobMutationError>()?
                    .map_err(|error| retry(STATUS_FAILED, error))?;
                Ok(Next::Done(resource))
            }
        }
    }
}

type RecordNext = Result<Next<String>, JobError>;

impl RecordCrateOperation {
    pub fn new(
        for_job: JobId,
        parent: &JobRecord,
        spec: &ExecutionSpec,
        saved_id: Option<Ulid>,
        serving: ServingNode,
    ) -> Self {
        let inputs = (spec.inputs.iter())
            .filter_map(|input| {
                let InputSource::S3 { bucket, key, .. } = &input.source else {
                    return None;
                };
                let captured = (parent.captured_inputs.iter())
                    .find(|captured| captured.destination_key == input.dest_key)?;
                Some(CrateInput {
                    dest_key: input.dest_key.clone(),
                    bucket: bucket.clone(),
                    key: key.clone(),
                    captured: captured.clone(),
                })
            })
            .collect();
        Self {
            for_job,
            parent: Box::new(parent.clone()),
            spec: Box::new(spec.clone()),
            saved_id,
            serving,
            document_id: saved_id.unwrap_or_else(Ulid::nil),
            inputs,
            devices: BTreeMap::new(),
            expect_remote: None,
            step: RecordStep::Mint,
        }
    }

    fn place(&self) -> Result<(NodeId, RealmId), JobError> {
        self.serving
            .ok_or_else(|| JobError::retryable("run crate needs a net handle"))
    }

    fn document_path(&self) -> String {
        format!("runs/{}", self.for_job)
    }

    fn auth(&self, realm_id: RealmId) -> AuthContext {
        AuthContext {
            user_id: self.parent.created_by,
            realm_id,
            path_restrictions: None,
            session: None,
        }
    }

    fn actor(&self) -> Result<Actor, JobError> {
        let (node_id, realm_id) = self.place()?;
        Ok(Actor {
            node_id,
            user_id: self.parent.created_by,
            realm_id,
        })
    }

    fn call(&mut self, step: RecordStep, call: IoCall) -> RecordNext {
        self.step = step;
        Ok(Next::Call(call))
    }

    fn check(&mut self) -> RecordNext {
        let (_, realm_id) = self.place()?;
        let check = CheckPermissionsOperation::new(CheckPermissionsConfig {
            auth_context: self.auth(realm_id),
            path: MetadataRegistryRecord::permission_path_for(
                &realm_id,
                self.spec.group_id,
                &self.document_path(),
                self.document_id,
            ),
            required_permission: Permission::WRITE,
        });
        self.call(RecordStep::Allowed, IoCall::child(check))
    }

    /// Asks where the next input came from. A version on another node is asked of that node as
    /// the job owner, under the owner's own READ.
    fn next_device(&mut self) -> RecordNext {
        let (node_id, realm_id) = self.place()?;
        let Some(input) = self.inputs.pop_front() else {
            let launch = read_launch_record(&self.parent);
            return self.call(RecordStep::Launch, IoCall::child(launch));
        };
        let version_id = input.captured.version_id;
        let call = match input.captured.source_node_id == node_id {
            true => IoCall::child(HeadObjectOperation::new(HeadObjectInput {
                bucket: input.bucket,
                key: input.key,
                version_id: Some(version_id),
            })),
            false => IoCall::child(RemoteLocationOperation::new(
                input.captured.source_node_id,
                LocationSummaryRequest {
                    realm_id,
                    bucket: input.bucket,
                    key: input.key,
                    version_id: Some(version_id),
                    auth_context: self.auth(realm_id),
                },
            )),
        };
        let remote = input.captured.source_node_id != node_id;
        self.step = RecordStep::Device(input.dest_key);
        self.expect_remote = remote.then_some(version_id);
        Ok(Next::Call(call))
    }

    /// The device one input version was published from. A version that is gone or not readable
    /// names no device; any other read failure retries the crate.
    fn device_of(&self, result: IoResult) -> Result<Option<String>, JobError> {
        const FAILED: &str = "run crate input provenance read failed";
        let Some(version_id) = self.expect_remote else {
            return match result.child::<HeadObjectResult, HeadObjectError>()? {
                Ok(head) => Ok(head.metadata.get(ORIGIN_DEVICE_TAG).cloned()),
                Err(
                    HeadObjectError::NoSuchKey
                    | HeadObjectError::NoSuchVersion
                    | HeadObjectError::DeleteMarker,
                ) => Ok(None),
                Err(error) => Err(retry(FAILED, error)),
            };
        };
        match result.child::<LocationSummary, LocationSummaryError>()? {
            Ok(summary) if summary.version_id == Some(version_id) => Ok(summary.origin_device),
            Ok(_) | Err(LocationSummaryError::Denied | LocationSummaryError::BucketNotFound) => {
                Ok(None)
            }
            Err(error) => Err(retry(FAILED, error)),
        }
    }

    fn create(&mut self, launch: Option<LaunchRecord>) -> RecordNext {
        let (node_id, realm_id) = self.place()?;
        let jsonld = build_crate_jsonld(
            &self.parent,
            &self.spec,
            (realm_id, Some(self.document_id)),
            &self.devices,
            launch.as_ref(),
        );
        let create = RouteCreateOperation::new(
            CreateDocumentOperation::new_generated_id(CreateDocumentConfig {
                actor: self.actor()?,
                group_id: self.spec.group_id,
                document_id: self.document_id,
                document_path: self.document_path(),
                public: false,
                payload: CreateDocumentPayload::RoCrate { jsonld },
            }),
            Some(node_id),
            Some(AuthToken::internal(self.auth(realm_id))),
        );
        self.call(RecordStep::Create, IoCall::child(create))
    }

    /// Queues the watch event of the created crate document, then records it as the run's
    /// written crate.
    fn written(&mut self, record: MetadataRegistryRecord, event_id: Ulid) -> RecordNext {
        let (_, realm_id) = self.place()?;
        let event = WatchEvent::metadata_created(
            realm_id,
            self.parent.created_by,
            record.group_id,
            record.document_id,
            &record.document_path,
            event_id,
        );
        let status = RunCrateStatus::Written {
            resource: record.document_id.to_string(),
        };
        let document_id = record.document_id;
        match watch_event_entry(&event) {
            Ok(entry) => {
                let step = RecordStep::Emitted {
                    status,
                    document_id,
                };
                self.call(step, outside_call(IoCall::Write(vec![entry])))
            }
            Err(error) => {
                warn!(job_id = %self.for_job, %error, "Run crate watch event failed");
                self.finish(status, Some(document_id))
            }
        }
    }

    /// Records the final status with the run link; a link the receipt wrote keeps its family.
    fn finish(&mut self, status: RunCrateStatus, run_crate: Option<Ulid>) -> RecordNext {
        let read = read_run_link(self.for_job);
        let step = RecordStep::Link { status, run_crate };
        self.call(step, IoCall::child(read))
    }

    fn put_outcome(
        &mut self,
        known: Option<RunLink>,
        status: RunCrateStatus,
        run_crate: Option<Ulid>,
    ) -> RecordNext {
        let link = RunLink {
            family: known.as_ref().and_then(|link| link.family),
            logical_job_id: known.and_then(|link| link.logical_job_id),
            group_id: self.spec.group_id,
            created_by: self.parent.created_by,
            run_crate,
        };
        let resource = match &status {
            RunCrateStatus::Written { resource } => resource.clone(),
            other => other.name().to_string(),
        };
        let put = put_crate_outcome(self.for_job, &status, &link);
        self.call(RecordStep::Outcome(resource), IoCall::child(put))
    }
}

/// How the job runtime takes the end of a run-crate job.
pub fn crate_outcome(result: Result<CrateRun, JobError>) -> JobRunOutcome {
    match result {
        Ok(CrateRun::Recorded(resource)) => {
            JobRunOutcome::Succeeded(JobResultPayload::RunCrate { resource })
        }
        Ok(CrateRun::NotReady(error)) => JobRunOutcome::Deferred(error),
        Err(error) => JobRunOutcome::Failed(error),
    }
}

fn retry(context: &str, error: impl std::fmt::Display) -> JobError {
    JobError::retryable(format!("{context}: {error}"))
}

fn is_transient(error: &MetadataWriteError) -> bool {
    crate::jobs::metadata_class::metadata_is_transient(error)
}

fn recorded(resource: impl Into<String>) -> WriteNext {
    Ok(Next::Done(CrateRun::Recorded(resource.into())))
}

fn execution_spec(record: &JobRecord) -> Option<&ExecutionSpec> {
    match &record.payload {
        JobPayload::Execution(spec) => Some(spec),
        _ => None,
    }
}

/// The contextual entity naming the node and site an execution ran on.
const SITE_ID: &str = "#execution-site";

fn env_entity(name: &str) -> String {
    format!("#env-{}", utf8_percent_encode(name, NON_ALPHANUMERIC))
}

/// Granted limits, the working directory and the compute backend as PropertyValues; unbounded
/// dimensions are omitted.
fn launch_properties(launch: &LaunchRecord) -> Vec<serde_json::Value> {
    let resources = &launch.resources;
    let cores = resources
        .nano_cpus
        .map(|nanos| (nanos as f64 / 1e9).to_string());
    let values = [
        ("cpu-cores", "CPU cores", cores),
        (
            "ram-bytes",
            "Memory bytes",
            resources.ram_bytes.map(|v| v.to_string()),
        ),
        (
            "disk-bytes",
            "Disk bytes",
            resources.disk_bytes.map(|v| v.to_string()),
        ),
        (
            "workspace-bytes",
            "Workspace bytes",
            resources.workspace_bytes.map(|v| v.to_string()),
        ),
        (
            "walltime-ms",
            "Walltime milliseconds",
            resources.walltime_ms.map(|v| v.to_string()),
        ),
        (
            "working-directory",
            "Working directory",
            launch.workdir.clone(),
        ),
        (
            "compute-backend",
            "Compute backend",
            Some(launch.backend.clone()).filter(|backend| !backend.is_empty()),
        ),
    ];
    values
        .into_iter()
        .filter_map(|(term, name, value)| {
            value.map(|value| {
                json!({
                    "@id": format!("#{term}"),
                    "@type": "PropertyValue",
                    "name": name,
                    "propertyID": format!("{TERMS}{term}"),
                    "value": value
                })
            })
        })
        .collect()
}

/// The contextual entity id of one device an input came from.
fn group_entity(group_id: Ulid) -> String {
    format!("#group-{group_id}")
}

/// What admission captured about an input beyond its bytes, as entities next to the file `id`:
/// a public source's pin, the bucket's metadata then, the releases that pin the version, and
/// whether that membership was checked everywhere.
fn capture_entities(
    id: &str,
    captured: &CapturedInput,
    file: &mut serde_json::Value,
) -> Vec<serde_json::Value> {
    let mut entities = Vec::new();
    let mut properties: Vec<serde_json::Value> = match file["additionalProperty"].take() {
        serde_json::Value::Null => Vec::new(),
        serde_json::Value::Array(values) => values,
        value => vec![value],
    };
    let mut property = |term: &str, name: &str, value: String| {
        let separator = if id.contains('#') { '-' } else { '#' };
        let property_id = format!("{id}{separator}{term}");
        properties.push(json!({ "@id": property_id.clone() }));
        json!({ "@id": property_id, "@type": "PropertyValue", "name": name, "value": value })
    };
    // A private source stays unnamed, its path included.
    if let Some(pin) = (captured.source_pin.as_ref()).filter(|pin| pin.url.is_some()) {
        let etag = match &captured.content {
            InputContent::Reference { etag, .. } => etag.clone(),
            InputContent::Blake3(_) => None,
        };
        let pinned = [
            ("source-path", "Source path", Some(pin.path.clone())),
            (
                "source-version",
                "Source version",
                pin.source_version.clone(),
            ),
            ("source-etag", "Source ETag", etag),
        ];
        for (term, name, value) in pinned {
            entities.extend(value.map(|value| property(term, name, value)));
        }
    }
    // The one of the version's equal sources that delivered the bytes, when anyone may read it.
    if let Some(url) = (captured.served_by.as_ref()).and_then(|pin| pin.url.clone()) {
        entities.push(property("source-served-by", "Served by", url));
    }
    if !captured.releases_complete {
        let mut marker = property(
            "release-membership",
            "Release membership",
            "incomplete".into(),
        );
        marker["propertyID"] = json!(RELEASE_MEMBERSHIP);
        marker["description"] = json!(RELEASE_INCOMPLETE);
        entities.push(marker);
    }
    let mut part_of = Vec::new();
    if let Some(metadata) = &captured.database {
        let described = &metadata.described;
        // Each captured description is its own snapshot, based on the dataset it was read from.
        let snapshot = serde_json::to_value(metadata).unwrap_or_default();
        let digest = blake3::hash(snapshot.to_string().as_bytes()).to_hex();
        let database_id = format!("#bucket-metadata-{}", &digest[..16]);
        let title = described.title.as_deref().unwrap_or("Bucket metadata");
        let mut database = json!({
            "@id": database_id.clone(),
            "@type": "Dataset",
            "name": format!("{title} (at admission)")
        });
        for (name, value) in [
            ("version", &described.version),
            ("license", &described.license),
            ("description", &described.description),
        ] {
            if let Some(value) = value {
                database[name] = json!(value);
            }
        }
        let links: Vec<_> = (described.identifiers.iter())
            .map(|identifier| json!(identifier.url))
            .collect();
        if !links.is_empty() {
            database["identifier"] = json!(links);
        }
        if let Some(dataset) = metadata.dataset {
            database["isBasedOn"] =
                json!({ "@id": MetadataRegistryRecord::graph_iri_for(dataset) });
        }
        part_of.push(json!({ "@id": database_id }));
        entities.push(database);
    }
    for release in &captured.releases {
        let release_id = release.crate_version.to_id();
        let upstream: Vec<_> = (release.upstream.iter())
            .map(|identifier| json!({ "@id": identifier.url }))
            .collect();
        let mut entity = json!({
            "@id": release_id.clone(),
            "@type": "Dataset",
            "name": format!("Release {}", release.label),
            "version": release.label
        });
        if !upstream.is_empty() {
            entity["isBasedOn"] = json!(upstream);
        }
        part_of.push(json!({ "@id": release_id }));
        entities.push(entity);
    }
    if !part_of.is_empty() {
        file["isPartOf"] = json!(part_of);
    }
    match properties.len() {
        0 => {}
        1 => file["additionalProperty"] = properties.remove(0),
        _ => file["additionalProperty"] = json!(properties),
    }
    entities
}

fn device_entity(device: &str) -> String {
    format!("#device-{device}")
}

/// RO-Crate 1.2 JSON-LD conforming to the Process Run Crate 0.5 profile. No
/// secrets are included (spec 16.10).
fn build_crate_jsonld(
    record: &JobRecord,
    spec: &ExecutionSpec,
    (realm_id, document_id): (RealmId, Option<Ulid>),
    devices: &BTreeMap<String, String>,
    launch: Option<&LaunchRecord>,
) -> String {
    // A local crate has no realm document yet, so its root is the crate folder itself.
    let root = document_id.map_or_else(
        || "./".to_string(),
        |document_id| format!("https://w3id.org/aruna/{document_id}"),
    );
    let action_id = format!("#run-{}", record.job_id);
    let agent_id = format!("#agent-{}", record.created_by);
    let software_id = format!("#software-{}", record.job_id);
    let container_id = format!("#container-{}", record.job_id);
    let image = record
        .attempt_intent
        .as_ref()
        .map(|intent| intent.pinned_image.as_str())
        .unwrap_or(spec.image.as_str());
    let (repository, pinned_tag, digest) = split_image(image);
    let (_, submitted_tag, _) = split_image(&spec.image);
    let (registry, image_name) = split_registry(&repository);
    let application_name = image_name.rsplit('/').next().unwrap_or(image_name.as_str());
    let run_name = spec
        .name
        .as_deref()
        .map(str::trim)
        .filter(|name| !name.is_empty())
        .map(str::to_string)
        .unwrap_or_else(|| format!("Run {application_name}"));
    let run_description = spec
        .description
        .as_deref()
        .map(str::trim)
        .filter(|description| !description.is_empty())
        .map(str::to_string)
        .unwrap_or_else(|| format!("Container execution using {application_name}"));

    let (exit_code, result_workspace, outputs) = match &record.result {
        Some(JobResultPayload::Execution {
            exit_code,
            workspace_bucket,
            outputs,
            ..
        }) => (*exit_code, workspace_bucket.clone(), outputs.clone()),
        _ => (None, None, Vec::new()),
    };
    let workspace = record.workspace_bucket.clone().or(result_workspace);
    let action_status = if record.state == JobState::Succeeded {
        "http://schema.org/CompletedActionStatus"
    } else {
        "http://schema.org/FailedActionStatus"
    };
    let command = command_line(spec);

    // Inputs are the action `object` and outputs its `result`, named by content where known.
    let mut used = BTreeSet::new();
    let mut extra = 0usize;
    // The exact version id joins the location as a second `contentUrl`, so readers can follow it.
    let exact = |node_id, location: &ObjectLocation, version_id| {
        VersionedObjectArn::new(
            realm_id,
            node_id,
            &location.bucket,
            &location.key,
            version_id,
        )
        .ok()
        .map(|arn| arn.to_w3id())
    };
    let mut entity = |location: ObjectLocation,
                      hash: Option<[u8; 32]>,
                      (version, by_version): (Option<String>, bool),
                      file: serde_json::Value| {
        // Without a hash, or when another input has the same bytes, a captured input's exact
        // version names it; another use of the same id gets its own local fragment.
        let candidate = match (hash, &version) {
            (Some(hash), Some(version)) if by_version && used.contains(&content_id(hash)) => {
                version.clone()
            }
            (Some(hash), _) => {
                let content = content_id(hash);
                match used.contains(&content) {
                    false => content,
                    true => location.to_url(),
                }
            }
            (None, Some(version)) if by_version => version.clone(),
            _ => location.to_url(),
        };
        let id = if used.insert(candidate.clone()) {
            candidate
        } else {
            extra += 1;
            let fallback = format!("#file-{extra}");
            used.insert(fallback.clone());
            fallback
        };
        let mut file = file.as_object().cloned().unwrap_or_default();
        DataEntity {
            id: id.clone(),
            location,
            local_path: None,
            size: None,
            encoding_format: None,
        }
        .apply(&mut file);
        if let Some(version) = version
            && let Some(url) = file.remove(CONTENT_URL)
        {
            file.insert(CONTENT_URL.into(), json!([url, version]));
        }
        (id, serde_json::Value::Object(file))
    };
    let mut used_devices = BTreeSet::new();
    let mut source_groups = BTreeSet::new();
    let mut link_properties = Vec::new();
    let mut context_entities = BTreeMap::new();
    let mut object_ids = Vec::with_capacity(spec.inputs.len());
    let mut part_ids = Vec::new();
    let mut files = Vec::new();
    for input in &spec.inputs {
        let InputSource::S3 { bucket, key, .. } = &input.source else {
            continue;
        };
        let name = input.name.clone().unwrap_or_else(|| input.dest_key.clone());
        let captured = record
            .captured_inputs
            .iter()
            .find(|captured| captured.destination_key == input.dest_key);
        let mut file = json!({ "@type": "File", "name": name });
        if let Some(captured) = captured {
            file["contentSize"] = json!(captured.bytes.to_string());
            // The group whose bucket held the input, and whether anyone may read it.
            file["sourceOrganization"] = json!({ "@id": group_entity(captured.source_group_id) });
            source_groups.insert(captured.source_group_id);
            if captured.public {
                file["conditionsOfAccess"] = json!("public");
            }
            // The run read the target; the link it named stays visible next to it.
            if let Some(link) = &captured.link {
                let id = format!("#link-{}", link_properties.len());
                file["additionalProperty"] = json!({ "@id": id });
                link_properties.push(json!({
                    "@id": id,
                    "@type": "PropertyValue",
                    "name": "Reached through link",
                    "propertyID": LINK_PROPERTY,
                    "value": link.to_w3id()
                }));
            }
        }
        // Only the device a version came from is named, never the local path it had there.
        if let Some(device) = devices.get(&input.dest_key) {
            file["isBasedOn"] = json!({ "@id": device_entity(device) });
            used_devices.insert(device.clone());
        } else if let Some(url) = captured
            .and_then(|captured| captured.source_pin.as_ref())
            .and_then(|pin| pin.url.as_ref())
        {
            // A reference names the public source it reads; a private one stays unnamed.
            file["isBasedOn"] = json!({ "@id": url });
        }
        let location = ObjectLocation {
            bucket: bucket.clone(),
            key: key.clone(),
        };
        let version = captured
            .and_then(|captured| exact(captured.source_node_id, &location, captured.version_id));
        let hash = captured.and_then(|captured| captured.content.blake3());
        let (id, mut file) = entity(location, hash, (version, captured.is_some()), file);
        if let Some(captured) = captured {
            for context_entity in capture_entities(&id, captured, &mut file) {
                let context_id = context_entity["@id"]
                    .as_str()
                    .unwrap_or_default()
                    .to_string();
                context_entities.entry(context_id).or_insert(context_entity);
            }
            // The bucket metadata and releases an input is part of are datasets the root lists.
            for part in file["isPartOf"].as_array().into_iter().flatten() {
                if let Some(part) = part["@id"].as_str()
                    && !part_ids.iter().any(|id| id == part)
                {
                    part_ids.push(part.to_string());
                }
            }
        }
        object_ids.push(json!({ "@id": id.clone() }));
        files.push(file);
        part_ids.push(id);
    }

    let mut result_ids = Vec::with_capacity(outputs.len());
    for output in &outputs {
        let file = json!({
            "@type": "File",
            "name": output.key.clone(),
            "contentSize": output.size.to_string(),
            "encodingFormat": key_content_type(&output.key)
        });
        let location = ObjectLocation {
            bucket: output.bucket.clone(),
            key: output.key.clone(),
        };
        let hash = output.digest.as_deref().and_then(parse_hash);
        let version = exact(output.node_id, &location, output.version_id);
        let (id, file) = entity(location, hash, (version, false), file);
        result_ids.push(json!({ "@id": id.clone() }));
        files.push(file);
        part_ids.push(id);
    }
    let has_part: Vec<serde_json::Value> = part_ids
        .iter()
        .map(|id| json!({ "@id": id.clone() }))
        .collect();

    let workspace_property = workspace.as_deref().map(|bucket| {
        json!({
            "@id": "#workspace-bucket",
            "@type": "PropertyValue",
            "name": "Workspace bucket",
            "propertyID": WORKSPACE_PROPERTY,
            "value": bucket
        })
    });
    let mut properties: Vec<serde_json::Value> = workspace_property.into_iter().collect();
    properties.extend(launch.map(launch_properties).unwrap_or_default());

    let mut action = json!({
        "@id": action_id.clone(),
        "@type": "CreateAction",
        "name": run_name.clone(),
        "agent": {"@id": agent_id.clone()},
        "instrument": {"@id": software_id.clone()},
        "containerImage": {"@id": container_id.clone()},
        "object": object_ids,
        "result": result_ids,
        "actionStatus": {"@id": action_status}
    });
    if let Some(map) = action.as_object_mut() {
        if !properties.is_empty() {
            let ids: Vec<_> = properties
                .iter()
                .map(|property| json!({ "@id": property["@id"].clone() }))
                .collect();
            map.insert("additionalProperty".to_string(), json!(ids));
        }
        if let Some(launch) = launch {
            map.insert("location".to_string(), json!({ "@id": SITE_ID }));
            let environment: Vec<_> = launch
                .env
                .keys()
                .map(|name| json!({ "@id": env_entity(name) }))
                .collect();
            if !environment.is_empty() {
                map.insert("environment".to_string(), json!(environment));
            }
        }
        if !command.is_empty() {
            map.insert("description".to_string(), json!(command));
        }
        if let Some(started) = record.started_at_ms {
            map.insert("startTime".to_string(), json!(rfc3339(started)));
        }
        if let Some(finished) = record.finished_at_ms {
            map.insert("endTime".to_string(), json!(rfc3339(finished)));
        }
        if let Some(code) = exit_code.filter(|code| *code != 0) {
            map.insert("error".to_string(), json!(format!("exit code {code}")));
        }
    }

    let mut software = json!({
        "@id": software_id,
        "@type": "SoftwareApplication",
        "name": application_name,
        "identifier": image
    });
    let image_url = image_url(&registry, &image_name);
    if let Some(map) = software.as_object_mut()
        && let Some(version) = submitted_tag
            .as_ref()
            .or(pinned_tag.as_ref())
            .or(digest.as_ref())
    {
        map.insert("softwareVersion".to_string(), json!(version));
    }

    let mut container = json!({
        "@id": container_id,
        "@type": "https://w3id.org/ro/terms/workflow-run#ContainerImage",
        "additionalType": {"@id": "https://w3id.org/ro/terms/workflow-run#DockerImage"},
        "identifier": image,
        "registry": registry,
        "name": image_name
    });
    if let Some(map) = container.as_object_mut() {
        if let Some(tag) = submitted_tag.as_ref().or(pinned_tag.as_ref()) {
            map.insert("tag".to_string(), json!(tag));
        }
        if let Some(sha256) = digest
            .as_deref()
            .and_then(|value| value.strip_prefix("sha256:"))
        {
            map.insert("sha256".to_string(), json!(sha256));
        }
        if let Some(url) = image_url {
            map.insert("url".to_string(), json!(url));
        }
    }

    let mut graph = vec![
        json!({
            "@id": "ro-crate-metadata.json",
            "@type": "CreativeWork",
            "conformsTo": {"@id": CRATE_PROFILE},
            "about": {"@id": root.clone()}
        }),
        json!({
            "@id": root,
            "@type": "Dataset",
            "name": run_name,
            "description": run_description,
            "datePublished": rfc3339(record.created_at_ms),
            "license": {"@id": "https://creativecommons.org/licenses/by/4.0/"},
            "conformsTo": {"@id": CRATE_PROFILE_IRI},
            "hasPart": has_part,
            "mentions": {"@id": action_id}
        }),
        action,
        json!({
            "@id": agent_id,
            "@type": "Person",
            "identifier": record.created_by.to_string()
        }),
        software,
        container,
        json!({
            "@id": CRATE_PROFILE_IRI,
            "@type": ["CreativeWork", "http://www.w3.org/ns/dx/prof/Profile"],
            "name": "Process Run Crate",
            "version": "0.5"
        }),
    ];
    graph.extend(files);
    graph.extend(used_devices.iter().map(|device| {
        json!({
            "@id": device_entity(device),
            "@type": "IndividualProduct",
            "name": "Aruna device",
            "identifier": device
        })
    }));
    graph.extend(source_groups.iter().map(|group_id| {
        json!({
            "@id": group_entity(*group_id),
            "@type": "Organization",
            "name": "Aruna group",
            "identifier": group_id.to_string()
        })
    }));
    graph.extend(link_properties);
    graph.extend(context_entities.into_values());
    graph.extend(properties);
    if let Some(launch) = launch {
        let mut site = json!({
            "@id": SITE_ID,
            "@type": "Place",
            "identifier": launch.node_id.to_string(),
            "additionalType": launch.executor_kind
        });
        if !launch.location.is_empty() {
            site["name"] = json!(launch.location);
        }
        graph.push(site);
        graph.extend(launch.env.iter().map(|(name, value)| {
            json!({
                "@id": env_entity(name),
                "@type": "PropertyValue",
                "name": name,
                "value": value
            })
        }));
    }

    json!({
        "@context": [
            CRATE_CONTEXT,
            WORKFLOW_RUN_CONTEXT,
            {
                "containerImage": "https://w3id.org/ro/terms/workflow-run#containerImage",
                "registry": "https://w3id.org/ro/terms/workflow-run#registry",
                "tag": "https://w3id.org/ro/terms/workflow-run#tag",
                "sha256": "https://w3id.org/ro/terms/workflow-run#sha256",
                "environment": "https://w3id.org/ro/terms/workflow-run#environment"
            }
        ],
        "@graph": graph
    })
    .to_string()
}

fn command_line(spec: &ExecutionSpec) -> String {
    spec.entrypoint
        .iter()
        .flatten()
        .chain(spec.command.iter())
        .map(|argument| quote_argument(argument.as_str()))
        .collect::<Vec<_>>()
        .join(" ")
}

fn quote_argument(argument: &str) -> String {
    if !argument.is_empty()
        && argument
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || b"%+,-./:=@_".contains(&byte))
    {
        return argument.to_string();
    }
    format!("'{}'", argument.replace('\'', "'\"'\"'"))
}

fn split_image(image: &str) -> (String, Option<String>, Option<String>) {
    let (name, digest) = image
        .split_once('@')
        .map_or((image, None), |(name, digest)| (name, Some(digest)));
    if let Some((repository, tag)) = name.rsplit_once(':')
        && !tag.contains('/')
    {
        return (
            repository.to_string(),
            Some(tag.to_string()),
            digest.map(str::to_string),
        );
    }
    (name.to_string(), None, digest.map(str::to_string))
}

fn split_registry(repository: &str) -> (String, String) {
    if let Some((registry, name)) = repository.split_once('/')
        && (registry.contains('.') || registry.contains(':') || registry == "localhost")
    {
        return (registry.to_string(), name.to_string());
    }
    let name = if repository.contains('/') {
        repository.to_string()
    } else {
        format!("library/{repository}")
    };
    ("docker.io".to_string(), name)
}

fn image_url(registry: &str, name: &str) -> Option<String> {
    let valid_name = name
        .bytes()
        .all(|byte| byte.is_ascii_alphanumeric() || b"-._/".contains(&byte));
    if name.is_empty() || !valid_name {
        return None;
    }
    match registry {
        "docker.io" | "index.docker.io" | "registry-1.docker.io" => {
            Some(format!("https://hub.docker.com/r/{name}"))
        }
        "ghcr.io" => Some(format!("https://ghcr.io/{name}")),
        _ => None,
    }
}

#[cfg(test)]
#[path = "crate_run_tests.rs"]
mod run_tests;

#[cfg(test)]
#[path = "crate_document_tests.rs"]
mod pure_tests;

/// Storage/profile boundary coverage for the crate generator; kept out of the
/// pure selection because it opens temporary Craqle and SHACL stores.
#[cfg(test)]
#[path = "stored_crate_tests.rs"]
mod tests;
