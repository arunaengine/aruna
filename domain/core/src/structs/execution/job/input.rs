//! Input and output selections of a job spec, and how composition resolves key collisions.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use super::identity::{JobExecutionClass, JobId, RETENTION_MS};
use super::local::AttemptIntent;
use crate::compute::runtimes::{
    SESSION_EXPIRY_TAG, SESSION_RUNTIME_TAG, SESSION_TAG, SESSION_TAG_NOTEBOOK,
};
use crate::errors::ConversionError;
use crate::id::NodeId;
use crate::plugin_installs::{InstallState, PluginInstall};
use crate::structs::checksum::ChecksumAlgorithm;
use crate::structs::execution::harvest::HarvestJobSpec;
use crate::structs::execution::staging::StagingStrategy;
use crate::structs::identity::auth::AuthContext;
use crate::structs::identity::realm::RealmId;
use crate::structs::persistent_id::MintPersistentSpec;
use crate::structs::placement::policy::PlacementPolicyRef;
use crate::structs::storage::blob::{BackendLocation, HiddenBlobKey};
use crate::structs::storage::storage_purge::StoragePurgeSpec;
use crate::types::GroupId;
use crate::user::id::UserId;
use byteview::ByteView;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use ulid::Ulid;

/// How an input is exposed to the task. Reference modes stage a copy today; the
/// non-copying durable binding waits on native reference reads.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum InputMode {
    Snapshot,
    Mount,
    /// Membership is fixed while the source content may advance.
    FloatingReference,
    /// Bound to the exact source version the request names.
    ExactReference,
}

/// How a composition resolves a destination key that is already claimed, either
/// by another input or by an object already in the destination bucket.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CollisionPolicy {
    #[default]
    Reject,
    Replace,
    KeepExisting,
}

impl CollisionPolicy {
    /// Stable wire and log spelling; never change an existing mapping.
    pub const fn name(self) -> &'static str {
        match self {
            CollisionPolicy::Reject => "reject",
            CollisionPolicy::Replace => "replace",
            CollisionPolicy::KeepExisting => "keep_existing",
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum CompositionError {
    #[error("composition key conflict on `{0}`")]
    KeyConflict(String),
    #[error("exact_reference input `{0}` requires a source version")]
    MissingVersion(String),
    #[error("floating_reference input `{0}` must not pin a source version")]
    PinnedVersion(String),
}

/// Resolve one destination key per input under `policy`. `Replace` keeps the last
/// claim, `KeepExisting` the first, and `Reject` fails the whole composition.
pub fn plan_composition(
    inputs: Vec<InputSelection>,
    policy: CollisionPolicy,
) -> Result<Vec<InputSelection>, CompositionError> {
    let mut planned: Vec<InputSelection> = Vec::with_capacity(inputs.len());
    for input in inputs {
        validate_input_version(&input)?;
        match planned
            .iter()
            .position(|existing| existing.dest_key == input.dest_key)
        {
            None => planned.push(input),
            Some(_) if policy == CollisionPolicy::KeepExisting => {}
            Some(index) if policy == CollisionPolicy::Replace => planned[index] = input,
            Some(_) => return Err(CompositionError::KeyConflict(input.dest_key)),
        }
    }
    Ok(planned)
}

fn validate_input_version(input: &InputSelection) -> Result<(), CompositionError> {
    let InputSource::S3 { version_id, .. } = &input.source else {
        return Ok(());
    };
    match input.mode {
        InputMode::ExactReference if version_id.is_none() => {
            Err(CompositionError::MissingVersion(input.dest_key.clone()))
        }
        InputMode::FloatingReference if version_id.is_some() => {
            Err(CompositionError::PinnedVersion(input.dest_key.clone()))
        }
        InputMode::Snapshot
        | InputMode::Mount
        | InputMode::FloatingReference
        | InputMode::ExactReference => Ok(()),
    }
}

/// Inline bytes one plugin task job may carry, all inputs together.
pub const MAX_INLINE_BYTES: usize = 64 * 1024;

/// Where an input comes from: an internal S3 object, or bytes a plugin wrote into the spec.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum InputSource {
    S3 {
        bucket: String,
        key: String,
        version_id: Option<String>,
    },
    /// Only plugin tasks carry it; it is never resolved, captured or transferred.
    Inline { bytes: Vec<u8> },
}

impl InputSource {
    pub fn is_inline(&self) -> bool {
        matches!(self, Self::Inline { .. })
    }
}

/// How many inputs name an object; only those are resolved, captured and planned.
pub fn object_count(inputs: &[InputSelection]) -> usize {
    inputs
        .iter()
        .filter(|input| !input.source.is_inline())
        .count()
}

/// One declared input and where it lands in the workspace bucket.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct InputSelection {
    pub source: InputSource,
    /// Node-local endpoint that owns the source object once the job is stored.
    pub source_node_id: Option<crate::id::NodeId>,
    /// Input name, unique across the run; nothing copies it into a bucket.
    pub dest_key: String,
    pub mode: InputMode,
    /// Absolute path inside the container; submission refuses an input without one.
    pub container_path: Option<String>,
    pub name: Option<String>,
    pub description: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum OutputDestination {
    S3 {
        bucket: String,
        key: String,
    },
    /// Below `prefix` in the group's run area on the node that executes the job, which the
    /// executing node binds when it captures the output; it is never pinned at admission.
    RunArea {
        prefix: String,
    },
}

/// The run area bucket of `group_id` on `node_id`: one reusable bucket per group and node,
/// owned by the group and named the same on every retry.
pub fn run_area_bucket(group_id: GroupId, node_id: NodeId) -> String {
    let node = hex::encode(&node_id.as_bytes()[..6]);
    format!("runs-{}-{node}", group_id.to_string().to_lowercase())
}

/// The folder below the output prefix that holds the task files of every run.
pub const AREA_FOLDER: &str = ".uwe/runs";

/// Whether `key` sits inside any run's internal `.uwe/runs/` area.
pub fn is_run_area(key: &str) -> bool {
    let prefix = format!("{AREA_FOLDER}/");
    let nested = format!("/{AREA_FOLDER}/");
    key.starts_with(&prefix) || key.contains(&nested)
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct OutputSelection {
    /// Absolute container path, which may carry POSIX 12.13 wildcards.
    pub container_path: String,
    /// Literal ancestor stripped from every matched path to build the
    /// destination key. Required with wildcards, absent otherwise.
    pub path_prefix: Option<String>,
    /// Node-local endpoint that owns the destination once the job is stored.
    pub destination_node_id: Option<crate::id::NodeId>,
    pub destination: OutputDestination,
    pub name: Option<String>,
    pub description: Option<String>,
}

/// A native output intent bound to the workspace bucket, which is derived from
/// the `JobId` and therefore unknown at submit time.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkspaceOutput {
    pub container_path: String,
    /// Destination key inside the workspace bucket.
    pub dest_key: String,
}

/// Resource ceilings requested for the container. `None` fills from backend defaults.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ComputeResources {
    pub cpu_cores: Option<u32>,
    pub ram_bytes: Option<u64>,
    pub disk_bytes: Option<u64>,
    pub max_walltime_ms: Option<u64>,
    pub preemptible: bool,
    pub gpus: Option<u32>,
}

/// Tags only the plugin host sets, on the jobs of plugin tasks; every job ingress refuses them.
pub const PLUGIN_TAG_PREFIX: &str = "aruna-engine.org/plugin-";
/// The plugin install a task job runs for.
pub const PLUGIN_INSTALL_TAG: &str = "aruna-engine.org/plugin-install";
/// The work row on the install's receiver that names the task job.
pub const PLUGIN_WORK_TAG: &str = "aruna-engine.org/plugin-work";
/// The container file the node reads into the work's report; never exported.
pub const PLUGIN_REPORT_TAG: &str = "aruna-engine.org/plugin-report";

/// Tags only the node sets, on the child jobs of a workflow run; every job ingress refuses them.
pub const WORKFLOW_TAG_PREFIX: &str = "aruna-engine.org/workflow-";
/// The run a child job belongs to; such a child may carry inline inputs and writes no run crate.
pub const WORKFLOW_RUN_TAG: &str = "aruna-engine.org/workflow-run";
/// The task key of a workflow child job.
pub const WORKFLOW_TASK_TAG: &str = "aruna-engine.org/workflow-task";
/// The control folder of a workflow child job, whose `exit` and `manifest` say what is saved.
pub const WORKFLOW_CONTROL_TAG: &str = "aruna-engine.org/workflow-control";
/// The vault secret bindings of a workflow child job, as JSON; never carries secret values.
pub const WORKFLOW_SECRETS_TAG: &str = "aruna-engine.org/workflow-secrets";
/// The storage rules a workflow run holds when it submits a child job, as JSON; every file the
/// job writes takes them over.
pub const WORKFLOW_RULES_TAG: &str = "aruna-engine.org/workflow-rules";
/// Marks an unprotected workflow child job so input staging refuses encrypted buckets.
pub const WORKFLOW_UNPROTECTED_TAG: &str = "aruna-engine.org/workflow-unprotected";

/// One vault secret binding carried by a workflow child job for attempt-time `vault_env` release.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct TaskSecretBinding {
    pub workflow_id: Ulid,
    pub scope: crate::structs::execution::workflow_run::WorkflowSecretScope,
    pub name: crate::secrets::SecretName,
    #[serde(default)]
    pub field: Option<String>,
}

/// Encodes the workflow child job's secret bindings for `WORKFLOW_SECRETS_TAG`.
pub fn encode_workflow_secrets(
    bindings: &BTreeMap<String, TaskSecretBinding>,
) -> Result<String, serde_json::Error> {
    serde_json::to_string(bindings)
}

/// Decodes the workflow child job's secret bindings from `tags`, if present.
pub fn parse_workflow_secrets(
    tags: &BTreeMap<String, String>,
) -> Result<BTreeMap<String, TaskSecretBinding>, serde_json::Error> {
    match tags.get(WORKFLOW_SECRETS_TAG) {
        Some(text) => serde_json::from_str(text),
        None => Ok(BTreeMap::new()),
    }
}

/// Encodes the storage rules of a workflow run for `WORKFLOW_RULES_TAG`.
pub fn encode_workflow_rules(rules: &[PlacementPolicyRef]) -> Result<String, serde_json::Error> {
    serde_json::to_string(rules)
}

/// Decodes the storage rules a workflow child job got from its run; empty for any other job.
pub fn parse_workflow_rules(
    tags: &BTreeMap<String, String>,
) -> Result<Vec<PlacementPolicyRef>, ConversionError> {
    let Some(text) = tags.get(WORKFLOW_RULES_TAG) else {
        return Ok(Vec::new());
    };
    let rules: Vec<PlacementPolicyRef> = serde_json::from_str(text)?;
    Ok(PlacementPolicyRef::canonical_set(&rules)?)
}

/// The first tag of `tags` only the node sets: a plugin task or workflow tag.
pub fn node_tag(tags: &BTreeMap<String, String>) -> Option<&str> {
    plugin_tag(tags).or_else(|| {
        tags.keys()
            .find(|key| key.starts_with(WORKFLOW_TAG_PREFIX))
            .map(String::as_str)
    })
}

/// The first tag of `tags` only the plugin host may set.
pub fn plugin_tag(tags: &BTreeMap<String, String>) -> Option<&str> {
    tags.keys()
        .find(|key| key.starts_with(PLUGIN_TAG_PREFIX))
        .map(String::as_str)
}

/// The install and work a task job names in its reserved tags.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Tagged {
    pub install_id: Ulid,
    pub work_id: Ulid,
}

/// Why the tags of a task job, or the install they name, do not let it run.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
pub enum TagError {
    #[error("the plugin task tags are malformed")]
    Malformed,
    /// No output names a path its `jobs.run` grant is checked on.
    #[error("a plugin task needs at least one output")]
    NoOutput,
    #[error("the plugin install is {0}")]
    Install(&'static str),
}

/// The install and work of a tagged spec; `None` for an ordinary job.
pub fn tagged(spec: &ExecutionSpec) -> Option<Result<Tagged, TagError>> {
    let install = spec.tags.get(PLUGIN_INSTALL_TAG);
    let work = spec.tags.get(PLUGIN_WORK_TAG);
    if install.is_none() && work.is_none() {
        return None;
    }
    let parse = |value: Option<&String>| Ulid::from_string(value?).ok();
    Some(match (parse(install), parse(work)) {
        _ if spec.file_outputs.is_empty() => Err(TagError::NoOutput),
        (Some(install_id), Some(work_id)) => Ok(Tagged {
            install_id,
            work_id,
        }),
        _ => Err(TagError::Malformed),
    })
}

/// The install of `installs` a tagged job names, when it is active and not paused.
pub fn named_install(
    installs: &[PluginInstall],
    tagged: Tagged,
) -> Result<&PluginInstall, TagError> {
    let install = (installs.iter())
        .find(|install| install.install_id == tagged.install_id)
        .ok_or(TagError::Install("removed or conflicting"))?;
    match (install.state, install.paused) {
        (InstallState::Active, false) => Ok(install),
        (_, true) => Err(TagError::Install("paused")),
        (state, _) => Err(TagError::Install(state.as_str())),
    }
}

/// The container plan carried by a `JobPayload::Execution`. Bounded per spec 16.2.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExecutionSpec {
    /// Workspace parent group; also the credential/crate authorization scope.
    pub group_id: GroupId,
    pub name: Option<String>,
    pub description: Option<String>,
    pub tags: BTreeMap<String, String>,
    pub image: String,
    /// Overrides the image ENTRYPOINT when set.
    pub entrypoint: Option<Vec<String>>,
    pub command: Vec<String>,
    pub workdir: Option<String>,
    pub env: BTreeMap<String, String>,
    pub resources: ComputeResources,
    /// Pin a backend wire kind (`docker`); `None` runs on any enabled backend.
    pub executor_constraint: Option<String>,
    pub inputs: Vec<InputSelection>,
    pub file_outputs: Vec<OutputSelection>,
    /// Native output intents, materialized into `file_outputs` by
    /// `resolve_outputs` once the workspace bucket name exists.
    pub workspace_outputs: Vec<WorkspaceOutput>,
    /// Declared output prefixes in the workspace, inventoried at completion.
    pub output_prefixes: Vec<String>,
    /// How a claimed destination key is resolved while composing the workspace.
    pub collision_policy: CollisionPolicy,
    /// Node-local backend name the run is pinned to; target admission sets it.
    pub backend: Option<String>,
    /// The node the run must execute on, set only by the server: for table writes and for the
    /// tasks of a restricted workflow run.
    pub target_node_id: Option<crate::id::NodeId>,
    /// The table commit the run finishes with, set only by the server's table job routes.
    pub table_job: Option<crate::structs::storage::table_job::TableJob>,
}

impl ExecutionSpec {
    /// Materialize workspace output intents against the resolved bucket.
    /// Deterministic across retries: the bucket name derives from the `JobId`.
    pub fn resolve_outputs(&mut self, bucket: &str, node_id: crate::id::NodeId) {
        for output in std::mem::take(&mut self.workspace_outputs) {
            self.file_outputs.push(OutputSelection {
                container_path: output.container_path,
                path_prefix: None,
                destination_node_id: Some(node_id),
                destination: OutputDestination::S3 {
                    bucket: bucket.to_string(),
                    key: output.dest_key,
                },
                name: None,
                description: None,
            });
        }
    }

    /// Binds every run area output to the group's run area bucket on `node_id`, the node that
    /// executes the job, and names that bucket when there was one.
    pub fn bind_run_areas(&mut self, node_id: NodeId) -> Option<String> {
        let bucket = run_area_bucket(self.group_id, node_id);
        let mut bound = false;
        for output in &mut self.file_outputs {
            if let OutputDestination::RunArea { prefix } = &output.destination {
                output.destination = OutputDestination::S3 {
                    bucket: bucket.clone(),
                    key: prefix.trim_matches('/').to_owned(),
                };
                output.destination_node_id = Some(node_id);
                bound = true;
            }
        }
        bound.then_some(bucket)
    }
}

impl ExecutionSpec {
    /// The catalog runtime of a notebook session; `None` for an ordinary run.
    pub fn session_runtime(&self) -> Option<String> {
        if self.tags.get(SESSION_TAG).map(String::as_str) != Some(SESSION_TAG_NOTEBOOK) {
            return None;
        }
        Some(
            self.tags
                .get(SESSION_RUNTIME_TAG)
                .cloned()
                .unwrap_or_default(),
        )
    }
}

/// Exact source details resolved at ingress and carried into the stored job
/// spec, so a forwarded planner never reinterprets a bucket on its own node.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct CapturedInput {
    pub destination_key: String,
    pub source_node_id: crate::id::NodeId,
    pub version_id: Ulid,
    pub content: InputContent,
    pub bytes: u64,
    pub policies: Vec<PlacementPolicyRef>,
    /// The group of the source bucket, under whose path the creator's READ admitted it.
    pub source_group_id: GroupId,
    /// The Everyone principal may read the source as well.
    pub public: bool,
    /// The link version the input named, when admission followed one to this source.
    pub link: Option<crate::structs::storage::replication::VersionedObjectArn>,
    /// The external source of a reference version.
    pub source_pin: Option<crate::structs::storage::origin::SourcePin>,
    /// The source that delivered a reference input's bytes when this node staged them; one of
    /// the version's equal sources. Mounted inputs read per range and name none.
    #[serde(default)]
    pub served_by: Option<crate::structs::storage::origin::SourcePin>,
    /// The source bucket's metadata and its dataset's description at admission.
    pub database: Option<crate::structs::storage::bucket_metadata::CapturedDatabase>,
    pub releases: Vec<crate::structs::storage::bucket_metadata::ReleaseRef>,
    /// Release membership was checked; false means `releases` proves nothing.
    pub releases_complete: bool,
    /// The source node's grant for exact reads of this input by the creator.
    pub grant: Option<crate::structs::storage::read_grant::SignedGrant>,
}

/// What binds the bytes of one captured input version.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum InputContent {
    /// The BLAKE3 of the stored bytes.
    Blake3([u8; 32]),
    /// A reference version, bound to the source observation its record keeps.
    Reference {
        etag: Option<String>,
        /// Every ranged read is bound to that observation, so the input may be mounted.
        range_bound: bool,
    },
}

impl InputContent {
    /// The content hash, which only a stored copy has.
    pub fn blake3(&self) -> Option<[u8; 32]> {
        match self {
            Self::Blake3(hash) => Some(*hash),
            Self::Reference { .. } => None,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct StagingJobItem {
    pub source_path: String,
    pub target_key: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct StagingJobPrefix {
    pub source_prefix: String,
    pub target_prefix: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct StagingJobSpec {
    pub auth_context: AuthContext,
    pub group_id: GroupId,
    pub node_id: NodeId,
    pub connector_id: Ulid,
    pub bucket: String,
    /// The destination bucket as submitted; a bucket recreated under the name ends the job.
    pub bucket_identity: crate::structs::storage::blob::BucketIdentity,
    pub strategy: StagingStrategy,
    pub items: Vec<StagingJobItem>,
    pub prefixes: Vec<StagingJobPrefix>,
    /// Name of an `md5sum` or `sha256sum` manifest below each prefix whose digests the
    /// imported files carry and a complete read must match.
    pub checksum_manifest: Option<String>,
    /// A table whose rows name the files or folders to import, instead of items and prefixes.
    pub table: Option<crate::structs::execution::table::TableImport>,
    /// Further sources each imported file gets, mapped from its source path.
    #[serde(default)]
    pub mirrors: Vec<crate::structs::execution::staging::SourceMapping>,
}

/// One native work of a plugin install, run on the install's receiver as its account. The
/// work row of the same id keeps its binding and state.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PluginWorkSpec {
    pub realm_id: RealmId,
    pub install_id: Ulid,
    pub work_id: Ulid,
    pub group_id: GroupId,
    pub action: PluginWorkAction,
}

/// What a plugin work does. Object paths are full permission paths on the receiver.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum PluginWorkAction {
    /// Copies one object into `target` as the version `version_id`, minted once.
    Copy {
        source: String,
        source_version: Option<Ulid>,
        target: String,
        version_id: Ulid,
    },
    /// Downloads the answer of the work row's request into `target` as the version `version_id`,
    /// minted once; `checksums` are expected digests, `max_bytes` an optional bound.
    Download {
        target: String,
        version_id: Ulid,
        checksums: Vec<(ChecksumAlgorithm, Vec<u8>)>,
        max_bytes: Option<u64>,
    },
    /// Sends one object version as the body of the work row's request, or as the file part of
    /// `form`; `version` pins it.
    Upload {
        source: String,
        version: Option<Ulid>,
        form: Option<UploadForm>,
    },
}

/// A multipart form an upload sends: the object as the file part `file_field`, named
/// `file_name`, beside small text fields.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct UploadForm {
    pub file_field: String,
    pub file_name: String,
    pub fields: Vec<(String, String)>,
}

/// One server-side object copy run outside a request, for a source whose bytes
/// sit behind a reference and must be pulled before they can be deduplicated.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct CopyJobSpec {
    pub auth_context: AuthContext,
    pub node_id: NodeId,
    pub source_bucket: String,
    pub source_key: String,
    pub source_version_id: Option<Ulid>,
    pub source_group_id: GroupId,
    pub dest_bucket: String,
    pub dest_key: String,
    pub group_id: GroupId,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum StagingJobPhase {
    Queued,
    Discovering,
    Inspecting,
    Registering,
    Downloading,
    Writing,
    Completed,
    Failed,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct StagingJobError {
    pub source_path: String,
    pub target_key: String,
    pub error: String,
}

/// A directory waiting in a job's durable queue, for sources without flat listing.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct StagingJobDirectory {
    pub source_path: String,
    pub target_prefix: String,
}

/// The listing a staging job is walking: a whole prefix when the source lists flat,
/// otherwise one directory, with the provider cursor of the next page.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct StagingWalk {
    pub source_path: String,
    pub target_prefix: String,
    pub cursor: Option<crate::structs::execution::source_access::ListCursor>,
    /// The queue row this directory came from, deleted with the walk's last page.
    pub queue_row: Option<u64>,
    /// In a distributed destination, the target key from which the walk lists the key ranges
    /// this node coordinates, one range after another; `None` starts at the first.
    pub from: Option<String>,
}

/// A checksum manifest being read in bounded chunks before its prefix is walked.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ManifestRead {
    pub source_path: String,
    pub offset: u64,
    /// The manifest as first observed; later chunks are read bound to it.
    pub observation: Option<crate::structs::execution::source_access::SourceMetadata>,
}

/// A table being read in bounded chunks; its folders wait in the directory queue.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct TableRead {
    /// Bytes read so far, after decompression for a gzip table.
    pub offset: u64,
    /// A connector table as first observed; later chunks are read bound to it.
    pub observation: Option<crate::structs::execution::source_access::SourceMetadata>,
    /// The version of an object table first read; later chunks read the same version.
    pub version_id: Option<Ulid>,
    /// The header, once the first chunk is read.
    pub columns: Option<Vec<String>>,
    pub gzip: Option<bool>,
    /// The table was read to its end; the state stays for its pinned version.
    pub done: bool,
}

/// Progress of a staging job. It stays small: positions and counters only, while directories
/// still to list wait in the separately paginated queue.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct StagingJobCheckpoint {
    pub phase: StagingJobPhase,
    /// Whether the source lists a prefix flat; decided from the connector kind on first run.
    pub flat: Option<bool>,
    /// Explicit items of the spec already handled.
    pub items_done: u64,
    /// Spec prefixes already started.
    pub prefixes_done: u64,
    pub walk: Option<StagingWalk>,
    pub manifest: Option<ManifestRead>,
    /// The table being read; `None` once it is read or when the job has none.
    pub table: Option<Box<TableRead>>,
    /// Queue rows `[queue_head, queue_tail)` are directories still to list.
    pub queue_head: u64,
    pub queue_tail: u64,
    pub items_current: u64,
    pub items_succeeded: u64,
    pub items_failed: u64,
    pub items_total: Option<u64>,
    pub bytes_current: u64,
    pub bytes_total: Option<u64>,
    pub bytes_discovered: u64,
    pub current_path: Option<String>,
    /// A bounded sample of per-item errors; `items_failed` counts every failure.
    pub errors: Vec<StagingJobError>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ImportRoCrateSource {
    Upload {
        upload_id: Ulid,
    },
    Object {
        bucket: String,
        key: String,
        version: Option<Ulid>,
    },
    Connector {
        group_id: GroupId,
        connector_id: Ulid,
        path: String,
    },
    Repository {
        group_id: GroupId,
        connector_id: Ulid,
        record_id: String,
        options: crate::repository::ImportOptions,
        /// Set when the import keeps a pull link or updates one.
        pull: Option<crate::repository::RepositoryPull>,
    },
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ImportRoCrateTarget {
    pub bucket: String,
    pub prefix: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ImportMetadataTarget {
    pub group_id: GroupId,
    pub path: String,
    pub public: bool,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RoCrateLimits {
    pub direct_upload_bytes: u64,
    pub import_source_bytes: u64,
    pub expanded_import_bytes: u64,
    pub export_artifact_bytes: u64,
    pub max_entries: u64,
    pub metadata_bytes: u64,
    pub key_bytes: u64,
    pub upload_retention_ms: u64,
    pub artifact_retention_ms: u64,
    pub max_active_jobs: u32,
    pub holder_ttl_ms: u64,
    pub holder_refresh_ms: u64,
}

impl Default for RoCrateLimits {
    fn default() -> Self {
        const GIB: u64 = 1024 * 1024 * 1024;
        const DAY_MS: u64 = 24 * 60 * 60 * 1000;
        Self {
            direct_upload_bytes: 8 * GIB,
            import_source_bytes: 100 * GIB,
            expanded_import_bytes: 100 * GIB,
            export_artifact_bytes: 100 * GIB,
            max_entries: 100_000,
            metadata_bytes: 16 * 1024 * 1024,
            key_bytes: 1024,
            upload_retention_ms: DAY_MS,
            artifact_retention_ms: RETENTION_MS,
            max_active_jobs: 4,
            holder_ttl_ms: DAY_MS,
            holder_refresh_ms: 8 * 60 * 60 * 1000,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ImportRoCrateSpec {
    pub auth_context: AuthContext,
    pub source: ImportRoCrateSource,
    pub target: ImportRoCrateTarget,
    pub metadata: ImportMetadataTarget,
    pub limits: RoCrateLimits,
    pub document_id: Ulid,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExportRoCrateSpec {
    pub destination: Option<crate::repository::RepositoryDestination>,
    pub auth_context: AuthContext,
    pub document_id: Ulid,
    pub limits: RoCrateLimits,
    /// Set for an export into another realm.
    pub selection: Option<ExportSelection>,
}

/// An export into another realm: only the `files` entities travel, every other File entity
/// stays a reference. No files means metadata only.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExportSelection {
    pub files: Vec<String>,
    pub audience: crate::structs::identity::realm::RealmId,
    pub intent_digest: String,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ReasonCode {
    Imported,
    Unlisted,
    Failed,
    NotAttempted,
    Included,
    External,
    Denied,
    Missing,
    Offline,
    Unsupported,
    PathSynthesized,
    UnrewrittenReference,
    SignatureDropped,
    UnsupportedCrateVersion,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct JobReportRow<T> {
    pub entry_key: String,
    pub code: ReasonCode,
    pub message: Option<String>,
    pub detail: T,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ImportReportDetail {
    pub archive_path: String,
    pub target_key: Option<String>,
    pub version_id: Option<Ulid>,
    pub blake3: Option<String>,
    pub size: Option<u64>,
    pub arn: Option<String>,
    pub w3id: Option<String>,
    pub validation: Option<crate::metadata::MetadataValidationViolation>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ExportReportSource {
    Local,
    Remote,
    Hash,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExportReportDetail {
    pub entity_id: String,
    pub zip_path: Option<String>,
    pub source: Option<ExportReportSource>,
    pub resolved_version: Option<Ulid>,
    pub validation: Option<crate::metadata::MetadataValidationViolation>,
}

pub type ImportReportRow = JobReportRow<ImportReportDetail>;
pub type ExportReportRow = JobReportRow<ExportReportDetail>;

/// The version of a reported input whose copy record could not be read.
pub const UNKNOWN_VERSION: &str = "unknown";

/// What one line of a session job's report says.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum SessionReportDetail {
    /// One object staged into the workspace bucket while the session ran.
    Input {
        dest_key: String,
        bytes: u64,
        blake3: String,
        source_node_id: String,
        version_id: String,
    },
    /// One object the session's own credential read or wrote.
    Touched {
        bucket: String,
        key: String,
        operation: String,
    },
    /// Why the session stopped: `ended`, `idle`, `walltime`, `cancelled` or
    /// `kernel_exit`.
    End { reason: String },
}

/// One line of a session job's report. It records what the session brought in
/// and why it stopped; cell traffic is never recorded.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SessionReportRow {
    pub entry_key: String,
    pub detail: SessionReportDetail,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ArtifactRef {
    pub location: BackendLocation,
    pub blake3: [u8; 32],
    pub size: u64,
    pub expires_at_ms: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RoCrateMediaType {
    Zip,
    Eln,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RoCrateUploadRecord {
    pub upload_id: Ulid,
    pub owner: UserId,
    pub location: BackendLocation,
    pub blake3: [u8; 32],
    pub size: u64,
    pub media_type: RoCrateMediaType,
    pub expires_at_ms: u64,
    pub claimed_by: Option<JobId>,
}

/// The storage key of one upload record.
pub fn upload_key(upload_id: Ulid) -> ByteView {
    ByteView::from(upload_id.to_bytes().to_vec())
}

/// Whether a bound upload can no longer start an import under an upload claim: it is unclaimed
/// and expired, or it is gone and no import job holds its import key.
pub fn upload_stale(record: Option<&RoCrateUploadRecord>, job_held: bool, now_ms: u64) -> bool {
    match record {
        Some(record) => record.claimed_by.is_none() && record.expires_at_ms <= now_ms,
        None => !job_held,
    }
}

/// Durable compensation for a hidden upload whose record cleanup was ambiguous.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RoCrateUploadCleanup {
    pub upload_id: Ulid,
    pub hidden_key: HiddenBlobKey,
}

impl RoCrateUploadCleanup {
    pub fn to_bytes(&self) -> Result<Vec<u8>, ConversionError> {
        Ok(postcard::to_allocvec(self)?)
    }

    pub fn from_bytes(bytes: &[u8]) -> Result<Self, ConversionError> {
        Ok(postcard::from_bytes(bytes)?)
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct RoCrateCheckpointRefs {
    pub hidden_locations: Vec<BackendLocation>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ImportRoCrateResult {
    pub document_id: Option<Ulid>,
    pub entries_total: u64,
    pub imported: u64,
    pub unlisted: u64,
    pub failed: u64,
    pub report_digest: [u8; 32],
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExportOmissionCounts {
    pub external: u64,
    pub denied: u64,
    pub missing: u64,
    pub offline: u64,
    pub unsupported: u64,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExportRoCrateResult {
    pub repository: Option<crate::repository::RepositoryRecord>,
    pub artifact: Option<ArtifactRef>,
    pub included: u64,
    pub omitted: ExportOmissionCounts,
    pub report_digest: [u8; 32],
}

/// Closed job payload enum, keeping the typed-queue discipline of `TaskKey` and
/// `DocumentOutboxEvent`. Additive-only until a version envelope lands (#286).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum JobPayload {
    /// Test-only executor. Idempotency key: the `cleanup_marker` file, which a
    /// re-driven or cancelled Probe removes so re-running from scratch is safe.
    Probe {
        steps: u32,
        step_sleep_ms: u64,
        fail_at: Option<u32>,
        panic_at: Option<u32>,
        cleanup_marker: Option<String>,
    },
    /// Run a container against an S3 workspace; the sole `ExternalAttempt` payload.
    Execution(ExecutionSpec),
    /// Follow-on internal obligation: write the run crate for a finished execution
    /// job. Idempotent by dedup key `run-crate/{JobId}`; a failure never affects
    /// the parent job.
    WriteRunCrate {
        for_job: JobId,
    },
    /// Durable internal obligation to revoke the workspace credential and remove
    /// the terminal backend attempt.
    TerminalCleanup {
        for_job: JobId,
        attempt: Option<AttemptIntent>,
        access_key: String,
    },
    Staging(StagingJobSpec),
    ImportRoCrate(ImportRoCrateSpec),
    ExportRoCrate(ExportRoCrateSpec),
    /// One run of a repository harvest source. Idempotent by harvest provenance
    /// keyed on `(namespace, source record id)`; safe to requeue.
    Harvest(HarvestJobSpec),
    /// Idempotent w3id persistent-identifier registration for a document.
    /// Idempotency key is the document id; a re-mint returns the same PID.
    MintPersistentId(MintPersistentSpec),
    /// One server-side permanent purge family, scoped to a file, prefix, or bucket.
    StoragePurge(StoragePurgeSpec),
    /// One object copy the request path handed off because its source must be
    /// pulled from a reference first. Safe to requeue: a rerun copies again.
    CopyObject(CopyJobSpec),
    /// Adds repository identifiers to a document's PID mapping. Internal and idempotent.
    RegisterIdentifiers(crate::structs::secondary_id::RegisterIdentifiersSpec),
    /// One run of a backend import rule. Safe to requeue: registered objects are skipped.
    BackendImport(crate::structs::storage::backend_import::BackendImportSpec),
    /// A purge that also deletes the linked-storage files of the purged versions.
    StoragePurgeFiles(StoragePurgeSpec),
    /// One webhook delivery of one notification. Safe to requeue: receivers deduplicate by id.
    WebhookDelivery(crate::structs::execution::webhook::WebhookDeliverySpec),
    /// One notification email. Safe to requeue: its message id stays the same.
    EmailDelivery(crate::structs::execution::email::EmailDeliverySpec),
    /// One native work of a plugin install. Safe to requeue: each action writes a version id
    /// minted once, and its attempts check the install again.
    PluginWork(PluginWorkSpec),
    /// One workflow run on this node. Safe to requeue: an attempt replays the stored run log and
    /// adopts the keyed child jobs of earlier attempts.
    WorkflowRun(Box<crate::structs::execution::workflow_run::WorkflowRunSpec>),
}

impl JobPayload {
    pub fn owner_group(&self) -> Option<GroupId> {
        match self {
            Self::Execution(spec) => Some(spec.group_id),
            Self::Staging(spec) => Some(spec.group_id),
            Self::ImportRoCrate(spec) => Some(spec.metadata.group_id),
            Self::Harvest(spec) => Some(spec.group_id),
            Self::StoragePurge(spec) | Self::StoragePurgeFiles(spec) => Some(spec.group_id),
            Self::CopyObject(spec) => Some(spec.group_id),
            Self::BackendImport(spec) => Some(spec.group_id),
            Self::PluginWork(spec) => Some(spec.group_id),
            Self::WorkflowRun(spec) => Some(spec.group_id),
            Self::Probe { .. }
            | Self::WriteRunCrate { .. }
            | Self::TerminalCleanup { .. }
            | Self::ExportRoCrate(_)
            | Self::MintPersistentId(_)
            | Self::RegisterIdentifiers(_)
            | Self::WebhookDelivery(_)
            | Self::EmailDelivery(_) => None,
        }
    }

    /// Stable discriminant string. Payload internals are never echoed verbatim.
    pub fn kind(&self) -> &'static str {
        match self {
            JobPayload::Probe { .. } => "probe",
            JobPayload::Execution(_) => "execution",
            JobPayload::Staging(_) => "staging",
            JobPayload::ImportRoCrate(_) => "import_rocrate",
            JobPayload::ExportRoCrate(_) => "export_rocrate",
            JobPayload::WriteRunCrate { .. } => "write_run_crate",
            JobPayload::TerminalCleanup { .. } => "terminal_cleanup",
            JobPayload::Harvest(_) => "harvest",
            JobPayload::MintPersistentId(_) => "mint_persistent_id",
            JobPayload::StoragePurge(_) => "storage_purge",
            JobPayload::CopyObject(_) => "copy_object",
            JobPayload::RegisterIdentifiers(_) => "register_identifiers",
            JobPayload::BackendImport(_) => "backend_import",
            JobPayload::StoragePurgeFiles(_) => "storage_purge_files",
            JobPayload::WebhookDelivery(_) => "webhook_delivery",
            JobPayload::EmailDelivery(_) => "email_delivery",
            JobPayload::PluginWork(_) => "plugin_work",
            JobPayload::WorkflowRun(_) => "workflow_run",
        }
    }

    /// Default progress unit for a freshly submitted job of this kind.
    pub fn progress_unit(&self) -> &'static str {
        match self {
            JobPayload::Probe { .. } => "steps",
            JobPayload::Execution(_) => "phases",
            JobPayload::Staging(_)
            | JobPayload::ImportRoCrate(_)
            | JobPayload::ExportRoCrate(_)
            | JobPayload::BackendImport(_) => "items",
            JobPayload::Harvest(_) => "records",
            JobPayload::StoragePurge(_) | JobPayload::StoragePurgeFiles(_) => "entries",
            JobPayload::CopyObject(_) | JobPayload::PluginWork(_) => "bytes",
            JobPayload::WorkflowRun(_) => "tasks",
            JobPayload::MintPersistentId(_)
            | JobPayload::WriteRunCrate { .. }
            | JobPayload::TerminalCleanup { .. }
            | JobPayload::RegisterIdentifiers(_)
            | JobPayload::WebhookDelivery(_)
            | JobPayload::EmailDelivery(_) => "steps",
        }
    }

    /// Execution class. Internal payloads are safe to requeue; external attempts
    /// are not. Only `Execution` drives an external container.
    pub fn execution_class(&self) -> JobExecutionClass {
        match self {
            JobPayload::Probe { .. }
            | JobPayload::Staging(_)
            | JobPayload::ImportRoCrate(_)
            | JobPayload::ExportRoCrate(_)
            | JobPayload::Harvest(_)
            | JobPayload::StoragePurge(_)
            | JobPayload::StoragePurgeFiles(_)
            | JobPayload::MintPersistentId(_)
            | JobPayload::WriteRunCrate { .. }
            | JobPayload::TerminalCleanup { .. }
            | JobPayload::CopyObject(_)
            | JobPayload::RegisterIdentifiers(_)
            | JobPayload::BackendImport(_)
            | JobPayload::WebhookDelivery(_)
            | JobPayload::EmailDelivery(_)
            | JobPayload::PluginWork(_)
            | JobPayload::WorkflowRun(_) => JobExecutionClass::InProcess,
            JobPayload::Execution(_) => JobExecutionClass::ExternalAttempt,
        }
    }

    pub fn is_internal(&self) -> bool {
        matches!(
            self,
            JobPayload::WriteRunCrate { .. }
                | JobPayload::TerminalCleanup { .. }
                | JobPayload::RegisterIdentifiers(_)
        )
    }

    pub fn is_rocrate(&self) -> bool {
        matches!(
            self,
            JobPayload::ImportRoCrate(_) | JobPayload::ExportRoCrate(_)
        )
    }

    /// Whether the dedup row is reclaimed when the job is pruned rather than when
    /// it reaches a terminal state. Replaying the request while the job is still
    /// retained must resolve to the same job identity and the same result.
    pub fn dedup_until_prune(&self) -> bool {
        self.is_rocrate()
            || matches!(
                self,
                JobPayload::MintPersistentId(_)
                    | JobPayload::StoragePurge(_)
                    | JobPayload::StoragePurgeFiles(_)
                    | JobPayload::WebhookDelivery(_)
                    | JobPayload::EmailDelivery(_)
                    | JobPayload::PluginWork(_)
                    | JobPayload::WorkflowRun(_)
            )
    }

    /// The purge a purge job runs, with or without its linked-storage files.
    pub fn purge_spec(&self) -> Option<&StoragePurgeSpec> {
        match self {
            JobPayload::StoragePurge(spec) | JobPayload::StoragePurgeFiles(spec) => Some(spec),
            _ => None,
        }
    }

    pub fn rocrate_limits(&self) -> Option<&RoCrateLimits> {
        match self {
            JobPayload::ImportRoCrate(spec) => Some(&spec.limits),
            JobPayload::ExportRoCrate(spec) => Some(&spec.limits),
            _ => None,
        }
    }

    /// Canonical plan digest: BLAKE3 over the logical postcard payload.
    /// The same idempotency identity with a matching digest is an idempotent
    /// create; a differing digest is a `JobPlanConflict`.
    pub fn plan_digest(&self) -> [u8; 32] {
        let mut payload = self.clone();
        match &mut payload {
            JobPayload::Execution(spec)
                if spec.tags.get(SESSION_TAG).map(String::as_str) == Some(SESSION_TAG_NOTEBOOK) =>
            {
                spec.tags.remove(SESSION_EXPIRY_TAG);
            }
            JobPayload::ExportRoCrate(spec) => {
                spec.auth_context.session = None;
                if let Some(credential) = spec
                    .destination
                    .as_mut()
                    .and_then(|destination| destination.credential.as_mut())
                {
                    credential.sealed = crate::credential_encryption::EncryptedS3Secret::empty();
                }
            }
            JobPayload::ImportRoCrate(spec) => {
                spec.auth_context.session = None;
                spec.document_id = Ulid::nil();
            }
            JobPayload::Staging(spec) => spec.auth_context.session = None,
            JobPayload::CopyObject(spec) => spec.auth_context.session = None,
            JobPayload::StoragePurge(spec) | JobPayload::StoragePurgeFiles(spec) => {
                spec.auth_context.session = None;
            }
            JobPayload::BackendImport(spec) => spec.auth_context.session = None,
            JobPayload::RegisterIdentifiers(spec) => spec.auth_context.session = None,
            // Idempotency is the document id alone: a re-mint by a different user
            // must match, not conflict, so the minter is excluded from the digest.
            JobPayload::MintPersistentId(spec) => spec.minted_by = UserId::default(),
            _ => {}
        }
        let bytes = postcard::to_allocvec(&payload).expect("payload postcard is infallible");
        *blake3::hash(&bytes).as_bytes()
    }
}
