//! The data calls of a run's coordinator: stat, list, read, upload and delivery. Each is decided
//! as the run's creator, never with the node's own rights; only the run's own area is exempt.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::{BTreeSet, VecDeque};

use aruna_core::bucket_read::{GetBucketError, GetBucketOperation};
use aruna_core::calls::{IoCall, IoError, IoResult, Next};
use aruna_core::effects::Effect;
use aruna_core::errors::BlobError;
use aruna_core::events::Event;
use aruna_core::id::NodeId;
use aruna_core::id_mint::IdMint;
use aruna_core::jobs::{JobEffect, JobEvent};
use aruna_core::operation::Operation;
use aruna_core::outbound::RangeEntry;
use aruna_core::request_policy::PolicyRequestExtras;
use aruna_core::stream::BackendStream;
use aruna_core::structs::checksum::HASH_SHA256;
use aruna_core::structs::execution::job::input::{AREA_FOLDER, is_run_area};
use aruna_core::structs::execution::workflow_run::{RunFile, RunOrigin, WorkflowRunRecord};
use aruna_core::structs::identity::auth::{AuthContext, Permission};
use aruna_core::structs::identity::realm::RealmConfigDocument;
use aruna_core::structs::placement::policy::PlacementPolicyRef;
use aruna_core::structs::storage::blob::{
    BackendLocation, BucketInfo, bucket_permission_path, object_permission_path,
};
use aruna_core::structs::storage::distribution::hint::mint_version;
use aruna_core::structs::storage::distribution::route::{ReadRoute, RouteError};
use aruna_core::structs::storage::distribution::snapshot::DistributionView;
use aruna_core::structs::storage::distribution::{DistributionBinding, SetPhase};
use aruna_core::structs::storage::link::LinkTarget;
use aruna_core::structs::storage::object_read::ObjectRangeRequest;
use aruna_core::structs::storage::origin::VersionOrigin;
use aruna_core::structs::storage::routing::{NodeRouting, RoutingSnapshot};
use aruna_ops_data::distribution::guard::GuardError;
use aruna_ops_data::distribution::routing::bound_view;
use aruna_ops_data::replication::bao_read::BaoReadOutput;
use aruna_ops_data::s3::object::get::{
    GetObjectError, GetObjectInput, GetObjectOperation, GetObjectResult, LinkedVersion,
};
use aruna_ops_data::s3::object::head::{
    HeadObjectError, HeadObjectInput, HeadObjectOperation, HeadObjectResult,
};
use aruna_ops_data::s3::object::member::read::{MemberRefusal, MemberTarget};
use aruna_ops_data::s3::object::member::write::WriteTargetOperation;
use aruna_ops_data::s3::object::pages::{ListRequest, ObjectPage};
use aruna_ops_data::s3::object::put::{
    PutObjectConfig, PutObjectError, PutObjectInput, PutObjectOperation, PutObjectResult,
};
use aruna_ops_identity::auth::error::{AuthorizeError, PolicyEnforcementError};
use aruna_ops_identity::auth::request_authorization::AuthorizeOperation;
use aruna_ops_identity::document_repository::{GetConfigError, GetConfigOperation};
use aruna_ops_identity::groups::routing::{BucketRules, RoutingInputsError, SnapshotOperation};
use aruna_ops_identity::placement::policy::gate::{
    GateContext, GateContextError, GateOperation, PolicyGateError,
};
use aruna_workflow_contract::host::{ListEntry, StorageEntry, UploadReceipt};
use aruna_workflow_contract::preflight::check_path;
use aruna_workflow_contract::{ContractError, DATA_CHUNK_BYTES, HostRpcResult};
use bytes::Bytes;
use ulid::Ulid;

use super::forward::{self, FileBody, ForwardFileOperation};
use super::remote::{
    self, FindPartOperation, ListFolderOperation, PartAnswer, RemoteReadOperation,
};
use super::rules::{AddRulesOperation, rules_answer};
use super::{RunChange, changed, creator_auth, start_call};
use crate::jobs::copy::source_length;
use crate::workflows::CatalogError;

/// The scheme of uploads only the coordinator held; they land in the run's area.
pub const STAGING_SCHEME: &str = "aruna-staging://";
/// Keys one listing page of a data call reads.
const LIST_KEYS: usize = 1000;

/// One object a data call names, resolved against the run.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Target {
    pub bucket: String,
    pub key: String,
    pub version: Option<Ulid>,
    /// The object lies in the run's own area, which the run wrote itself.
    pub owned: bool,
    /// The node that holds the exact version, when the address names one; `None` is this node.
    pub node: Option<NodeId>,
}

impl Target {
    /// The node that holds the object, when it is not `local`.
    pub fn remote(&self, local: NodeId) -> Option<NodeId> {
        self.node.filter(|node| *node != local)
    }
}

/// The bucket and key prefix of a run's area, ending in `/`; `None` without an output bucket. A run
/// with a bucket of its own for its task files has the area there.
pub fn area_of(record: &WorkflowRunRecord) -> Option<(String, String)> {
    let output = record.output.as_ref()?;
    let (bucket, base) = match &record.task_bucket {
        Some(bucket) => (bucket, ""),
        None => (&output.bucket, output.prefix.trim_end_matches('/')),
    };
    let folder = match base.is_empty() {
        true => AREA_FOLDER.to_owned(),
        false => format!("{base}/{AREA_FOLDER}"),
    };
    Some((bucket.clone(), format!("{folder}/{}/", record.run_id)))
}

/// The address the node gives the coordinator for a stored object version.
pub fn address_of(bucket: &str, key: &str, version: Option<Ulid>) -> String {
    format_address("aruna://", bucket, key, version, None)
}

/// The address of an object that `node` holds, like a task output in its run area there.
pub fn address_on(bucket: &str, key: &str, version: Option<Ulid>, node: NodeId) -> String {
    format_address("aruna://", bucket, key, version, Some(node))
}

/// Formats an `aruna://` or `s3://` address with percent-encoded key and optional version/node.
/// Unversioned remote addresses place `node` in the RFC 3986 authority (`node@bucket`) so CWL
/// `loadListing` and IRI joins preserve the holder across child paths.
pub(crate) fn format_address(
    scheme: &str,
    bucket: &str,
    key: &str,
    version: Option<Ulid>,
    node: Option<NodeId>,
) -> String {
    let key = aruna_workflow_contract::host::encode_key(key);
    match (version, node) {
        (Some(version), Some(node)) => {
            format!("{scheme}{bucket}/{key}?version={version}&node={node}")
        }
        (Some(version), None) => format!("{scheme}{bucket}/{key}?version={version}"),
        (None, Some(node)) => format!("{scheme}{node}@{bucket}/{key}"),
        (None, None) => format!("{scheme}{bucket}/{key}"),
    }
}

/// Parses an `aruna://` or `s3://` address into `(bucket, decoded_key, version, node)`.
pub(crate) fn parse_address(
    address: &str,
) -> Result<(String, String, Option<Ulid>, Option<NodeId>), ContractError> {
    let rest = (address.strip_prefix("aruna://"))
        .or_else(|| address.strip_prefix("s3://"))
        .ok_or_else(|| {
            ContractError::unsupported(format!("the address {address} is not served"))
        })?;
    let (path, query) = rest.split_once('?').unwrap_or((rest, ""));
    let (mut version, mut query_node) = (None, None);
    for pair in query.split('&').filter(|pair| !pair.is_empty()) {
        match pair.split_once('=') {
            Some(("version", text)) => {
                let parsed = Ulid::from_string(text)
                    .map_err(|_| ContractError::invalid(format!("{text} is no version id")))?;
                version = Some(parsed);
            }
            Some(("node", text)) => {
                let parsed = (text.parse::<NodeId>())
                    .map_err(|_| ContractError::invalid(format!("{text} is no node id")))?;
                query_node = Some(parsed);
            }
            _ => return Err(ContractError::invalid(format!("{address} names no object"))),
        }
    }
    let (authority, raw_key) = path.split_once('/').unwrap_or((path, ""));
    let (auth_node, bucket) = match authority.split_once('@') {
        Some((node_text, bucket)) => {
            let parsed = (node_text.parse::<NodeId>())
                .map_err(|_| ContractError::invalid(format!("{node_text} is no node id")))?;
            (Some(parsed), bucket)
        }
        None => (None, authority),
    };
    let node = match (auth_node, query_node) {
        (Some(a), Some(b)) if a != b => {
            return Err(ContractError::invalid(format!(
                "{address} names conflicting nodes"
            )));
        }
        (a, b) => a.or(b),
    };
    let key = aruna_workflow_contract::host::decode_key(raw_key)
        .ok_or_else(|| ContractError::invalid(format!("{address} names no object")))?;
    if bucket.is_empty() || key.split('/').any(|part| part == "..") {
        return Err(ContractError::invalid(format!("{address} names no object")));
    }
    Ok((bucket.to_owned(), key, version, node))
}

/// Parses an address among the values of a run. There a `?` before no `name=value` is part of the
/// name, as in a file pattern.
pub(crate) fn parse_value(
    text: &str,
) -> Result<(String, String, Option<Ulid>, Option<NodeId>), ContractError> {
    match text.split_once('?') {
        Some((_, rest)) if !rest.contains('=') => parse_address(&text.replace('?', "%3F")),
        _ => parse_address(text),
    }
}

/// The address of a file of a run as seen from `local`: it names its node only when another
/// node holds the exact version.
pub fn file_address(local: NodeId, file: &RunFile) -> Option<String> {
    let (bucket, key) = (file.bucket.as_deref()?, file.key.as_deref()?);
    let version = (file.version_id.as_deref()).and_then(|version| version.parse().ok());
    Some(match file.node_id.filter(|node| *node != local) {
        Some(node) => address_on(bucket, key, version, node),
        None => address_of(bucket, key, version),
    })
}

pub(super) fn folder_entry() -> StorageEntry {
    StorageEntry {
        directory: true,
        size: 0,
        modified_ms: None,
        version: None,
        sha256: None,
        aruna_id: None,
        endpoints: Vec::new(),
    }
}

/// Resolves an address of the contract: `aruna://` and `s3://` name a bucket and key with an
/// optional `?version=`, `aruna-staging://` a file in the run's area.
pub fn resolve(record: &WorkflowRunRecord, address: &str) -> Result<Target, ContractError> {
    let area = area_of(record);
    if let Some(rest) = address.strip_prefix(STAGING_SCHEME) {
        check_path(rest)?;
        let (bucket, prefix) = area.ok_or_else(no_area)?;
        return Ok(Target {
            bucket,
            key: format!("{prefix}staging/{rest}"),
            version: None,
            owned: true,
            node: None,
        });
    }
    let (bucket, key, version, node) = parse_address(address)?;
    let owned = node.is_none()
        && area
            .is_some_and(|(area_bucket, prefix)| area_bucket == bucket && key.starts_with(&prefix));
    Ok(Target {
        bucket,
        key,
        version,
        owned,
        node,
    })
}

/// Finds the group of a bucket and checks `permission` on an object path for the caller; the
/// check is skipped for the run's own area. Answers the bucket.
#[derive(Debug, PartialEq)]
pub struct ObjectAccessOperation {
    auth: AuthContext,
    node_id: NodeId,
    bucket: String,
    key: String,
    permission: Permission,
    check: bool,
    tool: Option<String>,
    /// The version that is read, or its newest one; a link leads from there.
    version: Option<Ulid>,
    info: Option<BucketInfo>,
    /// The bucket of the object asked for, once an assistant follows the links that start there.
    answer: Option<BucketInfo>,
    linked: BTreeSet<Ulid>,
    heading: bool,
}

impl Operation for ObjectAccessOperation {
    type Output = BucketInfo;
    type Error = CatalogError;

    fn first(&mut self) -> Result<Next<BucketInfo>, CatalogError> {
        let bucket = GetBucketOperation::new(self.bucket.clone());
        Ok(Next::Call(IoCall::child(bucket)))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<BucketInfo>, CatalogError> {
        if std::mem::replace(&mut self.heading, false) {
            return self.follow(result);
        }
        let Some(info) = self.info.take() else {
            let info = match result.child::<BucketInfo, GetBucketError>()? {
                Ok(info) => info,
                Err(GetBucketError::NotFound) => return Err(CatalogError::NotFound),
                Err(error) => return Err(CatalogError::Storage(error.to_string())),
            };
            if !self.check {
                return Ok(Next::Done(info));
            }
            let (realm, group) = (self.auth.realm_id, info.group_id);
            let path = match self.key.is_empty() {
                true => bucket_permission_path(realm, group, self.node_id, &self.bucket),
                false => {
                    object_permission_path(realm, group, self.node_id, &self.bucket, &self.key)
                }
            };
            self.info = Some(info);
            let check = AuthorizeOperation::new(
                realm,
                &self.auth,
                &path,
                &self.permission,
                PolicyRequestExtras::rest(),
            )
            .for_tool(self.tool.clone());
            return Ok(Next::Call(IoCall::child(check)));
        };
        // Policy state that could not be read is a fault to retry, not a refusal.
        match result.child::<(), AuthorizeError>()? {
            Ok(()) => self.allowed(info),
            Err(
                AuthorizeError::PermissionDenied
                | AuthorizeError::Policy(PolicyEnforcementError::Denied { .. }),
            ) => Err(CatalogError::Forbidden),
            Err(error) => Err(CatalogError::Storage(error.to_string())),
        }
    }

    fn expected_error(error: &CatalogError) -> bool {
        matches!(error, CatalogError::NotFound | CatalogError::Forbidden)
    }
}

impl ObjectAccessOperation {
    pub fn new(
        auth: &AuthContext,
        node_id: NodeId,
        (bucket, key): (&str, &str),
        permission: Permission,
    ) -> Self {
        Self {
            auth: auth.clone(),
            node_id,
            bucket: bucket.to_owned(),
            key: key.to_owned(),
            permission,
            check: true,
            tool: None,
            version: None,
            info: None,
            answer: None,
            linked: BTreeSet::new(),
            heading: false,
        }
    }

    /// Skips the permission check for objects the run wrote itself.
    pub fn owned(mut self, owned: bool) -> Self {
        self.check = !owned;
        self
    }

    /// Judges the bucket's policies for `tool` in addition to `rest`, also those of a file on this
    /// node that a link to be read leads to: the later read of it knows no tool any more.
    pub fn for_tool(mut self, tool: Option<String>) -> Self {
        self.tool = tool;
        self
    }

    /// Names the version that is read; a nil one stands for the newest.
    pub fn at_version(mut self, version: Ulid) -> Self {
        self.version = (!version.is_nil()).then_some(version);
        self
    }

    fn allowed(&mut self, info: BucketInfo) -> Result<Next<BucketInfo>, CatalogError> {
        let answer = self.answer.take().unwrap_or(info);
        if self.tool.is_none() || self.key.is_empty() || self.permission != Permission::READ {
            return Ok(Next::Done(answer));
        }
        self.answer = Some(answer);
        self.heading = true;
        let head = HeadObjectOperation::new(HeadObjectInput {
            bucket: self.bucket.clone(),
            key: self.key.clone(),
            version_id: self.version,
        });
        Ok(Next::Call(IoCall::child(head)))
    }

    fn follow(&mut self, result: IoResult) -> Result<Next<BucketInfo>, CatalogError> {
        let binding = match result.child::<HeadObjectResult, HeadObjectError>()? {
            Ok(head) => head.source_binding,
            Err(
                HeadObjectError::NoSuchKey
                | HeadObjectError::NoSuchVersion
                | HeadObjectError::DeleteMarker,
            ) => None,
            Err(error) => return Err(CatalogError::Storage(error.to_string())),
        };
        let target = binding.and_then(|binding| LinkTarget::of(&binding, self.auth.realm_id));
        match target.map(|target| target.arn) {
            Some(arn) if arn.node_id == self.node_id && self.linked.insert(arn.version) => {
                (self.bucket, self.key) = (arn.bucket, arn.key);
                self.version = Some(arn.version);
                self.first()
            }
            _ => Ok(Next::Done((self.answer.take()).ok_or(IoError::Unfinished)?)),
        }
    }
}

pub(crate) fn bucket_answer(result: IoResult) -> Result<BucketInfo, CatalogError> {
    result.child::<BucketInfo, CatalogError>()?
}

/// A refusal of an access check, as the coordinator reads it.
pub(crate) fn refusal(error: CatalogError, address: &str) -> Result<ContractError, CatalogError> {
    match error {
        CatalogError::NotFound => Ok(not_found(format!("{address} does not exist"))),
        CatalogError::Forbidden => Ok(denied(format!("the run's creator may not use {address}"))),
        other => Err(other),
    }
}

/// Refuses a folder of a distributed bucket unless this node knows every file below it, so that
/// a run never goes on with a part of them.
pub(super) fn whole_folder(
    route: Result<ReadRoute, GuardError>,
    address: &str,
) -> Result<(), CatalogError> {
    match route {
        Ok(ReadRoute::Local { catching_up: false }) => Ok(()),
        Ok(ReadRoute::Local { catching_up: true }) => Err(CatalogError::Unavailable(format!(
            "This node still copies the list of {address}. Try again later."
        ))),
        Ok(ReadRoute::Holder { .. }) => Err(CatalogError::Unsupported(format!(
            "Files of {address} lie on other nodes. Runs with encrypted data or a limited access \
             key, and runs that start automatically, cannot read them yet."
        ))),
        Err(error) => Err(CatalogError::Unavailable(error.to_string())),
    }
}

/// Who knows the `file` named `key`, and with `below` the folder of its name. In a split bucket a cut
/// may lie between the two. Another node counts only once each member is admitted.
pub(super) fn known_part(
    view: &DistributionView,
    member: Ulid,
    key: &str,
    (file, below): (bool, bool),
) -> Result<ReadRoute, GuardError> {
    let snapshot = view.snapshot();
    let admitted = |route| match route {
        ReadRoute::Holder { .. } if snapshot.phase == SetPhase::Pending => {
            Err(RouteError::Pending(snapshot.set_id()).into())
        }
        route => Ok(route),
    };
    if file {
        let route = snapshot.read_route(member, key, false)?;
        if !below || matches!(route, ReadRoute::Holder { .. }) {
            return admitted(route);
        }
    }
    admitted(snapshot.read_route(member, &folder(key), true)?)
}

/// Whether `member` coordinates every part of the folder named `key`, so that its own list is the
/// newest. A copy may still lack a file that was written on another node a moment ago.
pub(super) fn leads_folder(view: &DistributionView, member: Ulid, key: &str) -> bool {
    let ranges = view.snapshot().listed_ranges(&folder(key));
    ranges.iter().all(|range| range.coordinator == member)
}

/// A read-only data call of the coordinator.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum DataCall {
    Stat { address: String },
    List { address: String },
    Download { address: String, offset: u64 },
}

impl DataCall {
    pub(super) fn address(&self) -> &str {
        match self {
            Self::Stat { address } | Self::List { address } | Self::Download { address, .. } => {
                address
            }
        }
    }
}

/// Answers one stat, listing or chunk read of the coordinator as the run's creator.
#[derive(Debug, PartialEq)]
pub struct ReadDataOperation {
    run: WorkflowRunRecord,
    node_id: NodeId,
    call: DataCall,
    reported_version: Option<Ulid>,
    entries: Vec<ListEntry>,
    /// Other nodes coordinate files of the folder, which each page of it asks too.
    spread: bool,
    /// This node keeps a complete copy of the folder.
    copied: bool,
    /// The node that coordinates the name has no file of it, so it can only be one of a folder.
    missing: bool,
    step: Option<ReadStep>,
}

#[derive(Debug, PartialEq)]
struct ListState {
    target: Target,
    info: BucketInfo,
    stat: bool,
    pending: VecDeque<(String, ListEntry)>,
    checking: Option<ListEntry>,
    next_cursor: Option<String>,
}

#[derive(Debug, PartialEq)]
enum ReadStep {
    PinRemote(Target),
    PinAccess(Target, Target),
    PinEncrypt(Target, Target),
    PinHead(Target),
    Access(Target),
    /// Who coordinates the name in a split bucket.
    Part(Target, Box<BucketInfo>),
    /// A read at the node that coordinates the name.
    Elsewhere,
    Encryption(Target, Box<BucketInfo>),
    Head(Target, Box<BucketInfo>),
    Whole(Target, Box<BucketInfo>),
    Folder(Target, Box<BucketInfo>),
    List(Target, Box<BucketInfo>),
    Filter(Box<ListState>),
    Get(Target, Box<BucketInfo>),
    /// The storage rules of a link, before its target is read.
    Link(Target),
    Rules(Box<GetObjectResult>),
    Collect(Box<GetObjectResult>),
    Remote,
}

type ReadNext = Result<Next<HostRpcResult>, CatalogError>;

impl Operation for ReadDataOperation {
    type Output = HostRpcResult;
    type Error = CatalogError;

    fn first(&mut self) -> ReadNext {
        let raw = match resolve(&self.run, self.call.address()) {
            Ok(target) => target,
            Err(error) => return Self::failed(error),
        };
        let (pin, target) = remote::resolve_pin(&self.run, raw.clone(), self.node_id);
        if let Some(node) = target.remote(self.node_id) {
            let read = RemoteReadOperation::new(self.run.clone(), raw, node, self.call.clone());
            self.step = Some(ReadStep::Remote);
            return Ok(Next::Call(IoCall::child(read)));
        }
        if remote::is_link_alias(&pin, &target, self.node_id) {
            self.reported_version = pin.version;
            if let Some(holder) = pin.remote(self.node_id) {
                let Some(check) = remote::link_check(&self.run, holder, &pin) else {
                    return Self::failed(ContractError::invalid(
                        "an object on another node is read by its exact version",
                    ));
                };
                self.step = Some(ReadStep::PinRemote(target));
                return Ok(Next::Call(check));
            }
            let access = ObjectAccessOperation::new(
                &creator_auth(&self.run),
                self.node_id,
                (&pin.bucket, &pin.key),
                Permission::READ,
            )
            .owned(pin.owned);
            self.step = Some(ReadStep::PinAccess(pin, target));
            return Ok(Next::Call(IoCall::child(access)));
        }
        self.access_target(target)
    }

    fn next(&mut self, result: IoResult) -> ReadNext {
        match self.step.take().ok_or(IoError::Unfinished)? {
            ReadStep::PinRemote(target) => {
                use aruna_core::replication_protocol::BaoReadRefusal;
                use aruna_ops_data::replication::bao_read::BaoReadError;
                match result.child::<BaoReadOutput, BaoReadError>()? {
                    Ok(BaoReadOutput::Authorized) => self.access_target(target),
                    Ok(_) => Err(IoError::Unfinished.into()),
                    Err(BaoReadError::Refused(BaoReadRefusal::NotFound))
                        if matches!(self.call, DataCall::Stat { .. }) =>
                    {
                        Ok(Next::Done(HostRpcResult::StorageStat { entry: None }))
                    }
                    Err(BaoReadError::Refused(refusal)) => {
                        Self::failed(remote::refusal_error(refusal))
                    }
                    Err(error) => Self::failed(ContractError::internal(error.to_string())),
                }
            }
            ReadStep::PinAccess(pin, target) => match bucket_answer(result) {
                Ok(_) if !self.run.protected && !pin.owned => {
                    let key = aruna_core::types::Key::from(pin.bucket.as_bytes().to_vec());
                    self.step = Some(ReadStep::PinEncrypt(pin, target));
                    Ok(Next::Call(IoCall::Read(vec![(
                        aruna_core::keyspaces::BUCKET_ENCRYPTION_KEYSPACE,
                        key,
                    )])))
                }
                Ok(_) => self.head_pin(pin, target),
                Err(CatalogError::NotFound) if matches!(self.call, DataCall::Stat { .. }) => {
                    Ok(Next::Done(HostRpcResult::StorageStat { entry: None }))
                }
                Err(error) => Self::failed(refusal(error, self.call.address())?),
            },
            ReadStep::PinEncrypt(pin, target) => {
                let row = result.value()?;
                let settings =
                    aruna_core::structs::storage::encryption::BucketEncryption::from_row(
                        row.as_deref(),
                    )
                    .map_err(|error| CatalogError::Storage(error.to_string()))?;
                if settings.is_encrypted() {
                    return Self::failed(denied(
                        "encrypted inputs require a protected workflow run",
                    ));
                }
                self.head_pin(pin, target)
            }
            ReadStep::PinHead(target) => {
                match result.child::<HeadObjectResult, HeadObjectError>()? {
                    Ok(_) => self.access_target(target),
                    Err(
                        HeadObjectError::NoSuchKey
                        | HeadObjectError::NoSuchVersion
                        | HeadObjectError::DeleteMarker,
                    ) if matches!(self.call, DataCall::Stat { .. }) => {
                        Ok(Next::Done(HostRpcResult::StorageStat { entry: None }))
                    }
                    Err(
                        HeadObjectError::NoSuchKey
                        | HeadObjectError::NoSuchVersion
                        | HeadObjectError::DeleteMarker,
                    ) => Self::failed(not_found(format!("{} does not exist", self.call.address()))),
                    Err(error) => Err(CatalogError::Storage(error.to_string())),
                }
            }
            ReadStep::Access(target) => match bucket_answer(result) {
                Ok(info) if !self.run.protected && !target.owned => self.find_part(target, info),
                Ok(info) => self.accessed(target, info),
                Err(CatalogError::NotFound) if matches!(self.call, DataCall::Stat { .. }) => {
                    Ok(Next::Done(HostRpcResult::StorageStat { entry: None }))
                }
                Err(error) => Self::failed(refusal(error, self.call.address())?),
            },
            ReadStep::Part(target, info) => match result.child::<PartAnswer, CatalogError>()?? {
                PartAnswer::Here => self.check_encryption(target, info),
                PartAnswer::Missing => {
                    self.missing = true;
                    self.check_encryption(target, info)
                }
                PartAnswer::There(node, target) => {
                    let (run, call) = (self.run.clone(), self.call.clone());
                    self.step = Some(ReadStep::Elsewhere);
                    let read = RemoteReadOperation::new(run, target, node, call);
                    Ok(Next::Call(IoCall::child(read)))
                }
                PartAnswer::Refused(error) => Self::failed(error),
                PartAnswer::Described(_) | PartAnswer::Ruled(_) => Err(IoError::Unfinished.into()),
            },
            ReadStep::Elsewhere => match result.child::<HostRpcResult, CatalogError>()?? {
                HostRpcResult::Failed(error) => {
                    Self::failed(remote::not_missing(error, self.call.address()))
                }
                // Such a file would be copied to where all readers of the results can read it.
                HostRpcResult::StorageStat { entry: Some(entry) } if entry.sha256.is_none() => {
                    Self::failed(ContractError::unsupported(format!(
                        "{} lies on another node and has no SHA-256 checksum",
                        self.call.address()
                    )))
                }
                answer => Ok(Next::Done(answer)),
            },
            ReadStep::Encryption(target, info) => {
                let row = result.value()?;
                let settings =
                    aruna_core::structs::storage::encryption::BucketEncryption::from_row(
                        row.as_deref(),
                    )
                    .map_err(|error| CatalogError::Storage(error.to_string()))?;
                if settings.is_encrypted() {
                    return Self::failed(denied(
                        "encrypted inputs require a protected workflow run",
                    ));
                }
                self.accessed(target, *info)
            }
            ReadStep::Head(target, info) => self.headed(target, *info, result.child()?),
            ReadStep::Whole(target, mut info) => {
                let member = info.distribution.as_ref().map(|binding| binding.member_id);
                let member = member.unwrap_or_default();
                let asked = match &self.call {
                    DataCall::List { .. } => (false, true),
                    DataCall::Stat { .. } => (!self.missing, target.version.is_none()),
                    DataCall::Download { .. } => (true, false),
                };
                let split = result.child::<DistributionView, GuardError>()?;
                let led =
                    (split.as_ref()).is_ok_and(|view| leads_folder(view, member, &target.key));
                let route = split.and_then(|view| known_part(&view, member, &target.key, asked));
                self.copied = !led && matches!(route, Ok(ReadRoute::Local { catching_up: false }));
                self.spread = (self.copied || matches!(route, Ok(ReadRoute::Holder { .. })))
                    && target.version.is_none()
                    && remote::reads_parts(&self.run);
                if self.spread {
                    return self.accessed(target, *info);
                }
                match whole_folder(route, self.call.address()) {
                    // This node lists the folder alone, like one of its own bucket.
                    Ok(()) => {
                        info.distribution = None;
                        self.accessed(target, *info)
                    }
                    Err(CatalogError::Unsupported(text)) => {
                        Self::failed(ContractError::unsupported(text))
                    }
                    Err(error) => Err(error),
                }
            }
            ReadStep::Folder(target, info) => self.listed(target, *info, true, result),
            ReadStep::List(target, info) => self.listed(target, *info, false, result),
            ReadStep::Filter(state) => self.filtered(*state, result),
            ReadStep::Get(target, info) => self.got(target, *info, result),
            ReadStep::Link(target) => {
                rules_answer(result)?;
                self.read_linked(target)
            }
            ReadStep::Rules(object) => {
                rules_answer(result)?;
                self.collect(object)
            }
            ReadStep::Collect(object) => self.collected(*object, result),
            ReadStep::Remote => {
                let mut answer = result.child::<HostRpcResult, CatalogError>()??;
                // The next chunk is asked by the version of the link, which its target lacks.
                if let HostRpcResult::StorageChunk { version, .. } = &mut answer
                    && let Some(link) = self.reported_version
                {
                    *version = Some(link.to_string());
                }
                Ok(Next::Done(answer))
            }
        }
    }
}

impl ReadDataOperation {
    pub fn new(run: WorkflowRunRecord, node_id: NodeId, call: DataCall) -> Self {
        Self {
            run,
            node_id,
            call,
            reported_version: None,
            entries: Vec::new(),
            spread: false,
            copied: false,
            missing: false,
            step: None,
        }
    }

    /// Asks first who coordinates a named file of a split bucket, if the run may read it there.
    fn find_part(&mut self, target: Target, info: BucketInfo) -> ReadNext {
        let listed = matches!(self.call, DataCall::List { .. }) || target.key.ends_with('/');
        if listed || info.distribution.is_none() || !remote::reads_parts(&self.run) {
            return self.check_encryption(target, Box::new(info));
        }
        let auth = creator_auth(&self.run);
        let find = FindPartOperation::new(auth, self.node_id, target.clone());
        self.step = Some(ReadStep::Part(target, Box::new(info)));
        Ok(Next::Call(IoCall::child(find)))
    }

    fn check_encryption(&mut self, target: Target, info: Box<BucketInfo>) -> ReadNext {
        let key = aruna_core::types::Key::from(target.bucket.as_bytes().to_vec());
        self.step = Some(ReadStep::Encryption(target, info));
        Ok(Next::Call(IoCall::Read(vec![(
            aruna_core::keyspaces::BUCKET_ENCRYPTION_KEYSPACE,
            key,
        )])))
    }

    /// Asks once whether this node knows what lies at the target and below it, which a distributed
    /// bucket may keep on other nodes.
    fn ask_whole(&mut self, target: &Target, info: &BucketInfo) -> Option<IoCall> {
        let binding = info.distribution.as_ref();
        let binding = binding.filter(|_| !target.owned && !self.spread)?;
        self.step = Some(ReadStep::Whole(target.clone(), Box::new(info.clone())));
        Some(IoCall::child(bound_view(binding)))
    }

    fn failed(error: ContractError) -> ReadNext {
        Ok(Next::Done(HostRpcResult::Failed(error)))
    }

    fn accessed(&mut self, target: Target, info: BucketInfo) -> ReadNext {
        match self.call.clone() {
            // A copy here may still have the file that the coordinating node has no more.
            DataCall::Stat { .. } if self.missing => {
                self.headed(target, info, Err(HeadObjectError::NoSuchKey))
            }
            DataCall::Download { address, .. } if self.missing => {
                Self::failed(not_found(format!("{address} does not exist")))
            }
            DataCall::Stat { .. } => {
                let head = HeadObjectOperation::new(HeadObjectInput {
                    bucket: target.bucket.clone(),
                    key: target.key.clone(),
                    version_id: target.version,
                });
                self.step = Some(ReadStep::Head(target, Box::new(info)));
                Ok(Next::Call(IoCall::child(head)))
            }
            DataCall::List { .. } => {
                if let Some(ask) = self.ask_whole(&target, &info) {
                    return Ok(Next::Call(ask));
                }
                if !target.owned
                    && remote::has_captured_dir(
                        &self.run,
                        self.node_id,
                        self.node_id,
                        &target.bucket,
                        &target.key,
                    )
                {
                    let pending = remote::captured_pins(
                        &self.run,
                        self.node_id,
                        self.node_id,
                        &target.bucket,
                        &target.key,
                    );
                    return self.check_next(ListState {
                        target,
                        info,
                        stat: false,
                        pending: pending.into(),
                        checking: None,
                        next_cursor: None,
                    });
                }
                self.list(target, info, None)
            }
            DataCall::Download { offset, .. } => {
                let get = GetObjectOperation::new(GetObjectInput {
                    bucket: target.bucket.clone(),
                    key: target.key.clone(),
                    version_id: target.version,
                    range: Some(ObjectRangeRequest::StartEnd {
                        start: offset,
                        end: offset + DATA_CHUNK_BYTES as u64 - 1,
                    }),
                    group_id: info.group_id,
                    user_identity: self.run.created_by,
                    realm_id: self.run.realm_id,
                    node_id: self.node_id,
                })
                .with_disallow_encrypted(!self.run.protected && !target.owned);
                self.step = Some(ReadStep::Get(target, Box::new(info)));
                Ok(Next::Call(IoCall::child(get)))
            }
        }
    }

    /// One listing page below the target, as a folder; a stat lists keys to check for a visible
    /// entry.
    fn list(&mut self, target: Target, mut info: BucketInfo, cursor: Option<String>) -> ReadNext {
        // The own area of a run lies here also in a split bucket.
        info.distribution = info.distribution.filter(|_| self.spread);
        let stat = matches!(self.call, DataCall::Stat { .. });
        let request = ListRequest {
            bucket: target.bucket.clone(),
            prefix: Some(folder(&target.key)),
            delimiter: Some("/".into()),
            cursor,
            limit: if stat && target.owned { 1 } else { LIST_KEYS },
            partial: false,
        };
        let node = (self.node_id, self.run.realm_id);
        let list = ListFolderOperation::new(&creator_auth(&self.run), node, &info, request)
            .with_copy(self.copied);
        self.step = Some(match stat {
            true => ReadStep::Folder(target, Box::new(info)),
            false => ReadStep::List(target, Box::new(info)),
        });
        Ok(Next::Call(IoCall::child(list)))
    }

    fn headed(
        &mut self,
        target: Target,
        info: BucketInfo,
        head: Result<HeadObjectResult, HeadObjectError>,
    ) -> ReadNext {
        let missing = matches!(
            head,
            Err(HeadObjectError::NoSuchKey
                | HeadObjectError::NoSuchVersion
                | HeadObjectError::DeleteMarker)
        );
        if missing && let Some(ask) = self.ask_whole(&target, &info) {
            return Ok(Next::Call(ask));
        }
        match head {
            Ok(_) if target.key.ends_with('/') => Ok(Next::Done(HostRpcResult::StorageStat {
                entry: Some(Self::folder_entry()),
            })),
            Ok(head) => {
                let version = self
                    .reported_version
                    .or(head.resolved_version_id)
                    .or(head.version_id);
                let entry = StorageEntry {
                    directory: false,
                    size: source_length(&head).unwrap_or_default(),
                    modified_ms: (head.version_created_at)
                        .and_then(|time| time.duration_since(std::time::UNIX_EPOCH).ok())
                        .and_then(|elapsed| i64::try_from(elapsed.as_millis()).ok()),
                    version: version.map(|version| version.to_string()),
                    sha256: head.location.as_ref().and_then(sha256_of),
                    aruna_id: version.map(|version| version.to_string()),
                    endpoints: Vec::new(),
                };
                Ok(Next::Done(HostRpcResult::StorageStat {
                    entry: Some(entry),
                }))
            }
            Err(
                HeadObjectError::NoSuchKey
                | HeadObjectError::NoSuchVersion
                | HeadObjectError::DeleteMarker,
            ) if target.version.is_none() => {
                if !target.owned
                    && remote::has_captured_dir(
                        &self.run,
                        self.node_id,
                        self.node_id,
                        &target.bucket,
                        &target.key,
                    )
                {
                    let pending = remote::captured_pins(
                        &self.run,
                        self.node_id,
                        self.node_id,
                        &target.bucket,
                        &target.key,
                    );
                    if pending.is_empty() {
                        // An admitted empty root is a folder, whose READ is checked already. Nothing
                        // else without entries was there when the run started.
                        let prefix = folder(&target.key);
                        let root = self.run.directory_roots.iter().any(|root| {
                            root.source_node_id.is_none_or(|node| node == self.node_id)
                                && root.bucket == target.bucket
                                && root.prefix == prefix
                        });
                        return Ok(Next::Done(HostRpcResult::StorageStat {
                            entry: root.then(Self::folder_entry),
                        }));
                    }
                    return self.check_next(ListState {
                        target,
                        info,
                        stat: true,
                        pending: pending.into(),
                        checking: None,
                        next_cursor: None,
                    });
                }
                self.list(target, info, None)
            }
            Err(
                HeadObjectError::NoSuchKey
                | HeadObjectError::NoSuchVersion
                | HeadObjectError::DeleteMarker,
            ) => Ok(Next::Done(HostRpcResult::StorageStat { entry: None })),
            Err(error) => Err(CatalogError::Storage(error.to_string())),
        }
    }

    fn folder_entry() -> StorageEntry {
        folder_entry()
    }

    fn listed(
        &mut self,
        target: Target,
        info: BucketInfo,
        stat: bool,
        result: IoResult,
    ) -> ReadNext {
        let listed = result.child::<ObjectPage<RangeEntry>, CatalogError>()??;
        if target.owned {
            if stat {
                let exists = !(listed.objects.is_empty() && listed.prefixes.is_empty());
                return Ok(Next::Done(HostRpcResult::StorageStat {
                    entry: exists.then(Self::folder_entry),
                }));
            }
            let prefix = folder(&target.key);
            let name = |key: &str| {
                key.strip_prefix(&prefix)
                    .unwrap_or(key)
                    .trim_end_matches('/')
                    .to_owned()
            };
            for object in &listed.objects {
                if object.key == prefix {
                    continue;
                }
                self.entries.push(ListEntry {
                    name: name(&object.key),
                    directory: false,
                });
            }
            for common in &listed.prefixes {
                self.entries.push(ListEntry {
                    name: name(common),
                    directory: true,
                });
            }
            return match listed.next_cursor {
                Some(cursor) => self.list(target, info, Some(cursor)),
                None => Ok(Next::Done(HostRpcResult::StorageList {
                    entries: std::mem::take(&mut self.entries),
                })),
            };
        }
        let prefix = folder(&target.key);
        let name = |key: &str| {
            key.strip_prefix(&prefix)
                .unwrap_or(key)
                .trim_end_matches('/')
                .to_owned()
        };
        let mut pending = VecDeque::with_capacity(listed.objects.len() + listed.prefixes.len());
        for object in listed.objects {
            if !stat && object.key == prefix {
                continue;
            }
            let display = name(&object.key);
            pending.push_back((
                object.key,
                ListEntry {
                    name: display,
                    directory: false,
                },
            ));
        }
        for common in listed.prefixes {
            let display = name(&common);
            pending.push_back((
                common,
                ListEntry {
                    name: display,
                    directory: true,
                },
            ));
        }
        self.check_next(ListState {
            target,
            info,
            stat,
            pending,
            checking: None,
            next_cursor: listed.next_cursor,
        })
    }

    fn check_next(&mut self, mut state: ListState) -> ReadNext {
        if let Some((key, entry)) = state.pending.pop_front() {
            let auth = creator_auth(&self.run);
            let path = object_permission_path(
                auth.realm_id,
                state.info.group_id,
                self.node_id,
                &state.target.bucket,
                &key,
            );
            let check = AuthorizeOperation::new(
                auth.realm_id,
                &auth,
                &path,
                &Permission::READ,
                PolicyRequestExtras::rest(),
            );
            state.checking = Some(entry);
            self.step = Some(ReadStep::Filter(Box::new(state)));
            return Ok(Next::Call(IoCall::child(check)));
        }
        if let Some(cursor) = state.next_cursor.take() {
            return self.list(state.target, state.info, Some(cursor));
        }
        if state.stat {
            return Ok(Next::Done(HostRpcResult::StorageStat { entry: None }));
        }
        Ok(Next::Done(HostRpcResult::StorageList {
            entries: std::mem::take(&mut self.entries),
        }))
    }

    fn filtered(&mut self, mut state: ListState, result: IoResult) -> ReadNext {
        let entry = state.checking.take();
        match result.child::<(), AuthorizeError>()? {
            Ok(()) => {
                if state.stat {
                    return Ok(Next::Done(HostRpcResult::StorageStat {
                        entry: Some(Self::folder_entry()),
                    }));
                }
                if let Some(entry) = entry {
                    if let Some(existing) = self.entries.iter_mut().find(|e| e.name == entry.name) {
                        existing.directory |= entry.directory;
                    } else {
                        self.entries.push(entry);
                    }
                }
            }
            Err(
                AuthorizeError::PermissionDenied
                | AuthorizeError::Policy(PolicyEnforcementError::Denied { .. }),
            ) => {}
            Err(error) => return Err(CatalogError::Storage(error.to_string())),
        }
        self.check_next(state)
    }

    fn got(&mut self, target: Target, info: BucketInfo, result: IoResult) -> ReadNext {
        let object = match result.child::<GetObjectResult, GetObjectError>()? {
            Ok(object) => object,
            Err(GetObjectError::InvalidRange) => {
                let version = self
                    .reported_version
                    .or(target.version)
                    .map(|version| version.to_string());
                return Ok(Next::Done(HostRpcResult::StorageChunk {
                    bytes: Vec::new(),
                    eof: true,
                    version,
                }));
            }
            Err(GetObjectError::NoSuchKey | GetObjectError::NoSuchVersion) => {
                if let Some(ask) = self.ask_whole(&target, &info) {
                    return Ok(Next::Call(ask));
                }
                return Self::failed(not_found(format!("{} does not exist", target.key)));
            }
            Err(GetObjectError::EncryptedDisallowed) => {
                return Self::failed(denied("encrypted inputs require a protected workflow run"));
            }
            Err(GetObjectError::Link(linked)) => return self.follow_link(&linked),
            Err(error) => return Err(CatalogError::Storage(error.to_string())),
        };
        // The run holds the storage rules of the file before it sees any of its content.
        let name = format!("the file {}", self.call.address());
        let file = (name, object.source_policies.clone());
        let object = Box::new(object);
        match AddRulesOperation::before(&self.run, vec![file]) {
            Some(add) => {
                self.step = Some(ReadStep::Rules(object));
                Ok(Next::Call(add))
            }
            None => self.collect(object),
        }
    }

    /// Goes on at the target of a link, once, and keeps answering with the version of the link.
    fn follow_link(&mut self, linked: &LinkedVersion) -> ReadNext {
        let address = self.call.address();
        if self.reported_version.is_some() {
            return Self::failed(link_chain(address));
        }
        let link = (
            format!("the link {address}"),
            linked.source_policies.clone(),
        );
        self.reported_version = Some(linked.version_id);
        let target = link_target(linked, &self.run)?;
        match AddRulesOperation::before(&self.run, vec![link]) {
            Some(add) => {
                self.step = Some(ReadStep::Link(target));
                Ok(Next::Call(add))
            }
            None => self.read_linked(target),
        }
    }

    fn read_linked(&mut self, target: Target) -> ReadNext {
        let Some(node) = target.remote(self.node_id) else {
            return self.access_target(target);
        };
        let read = RemoteReadOperation::new(self.run.clone(), target, node, self.call.clone());
        self.step = Some(ReadStep::Remote);
        Ok(Next::Call(IoCall::child(read)))
    }

    fn collect(&mut self, mut object: Box<GetObjectResult>) -> ReadNext {
        let stream = std::mem::replace(&mut object.blob, BackendStream::empty());
        let collect = JobEffect::CollectUpTo {
            stream,
            limit: DATA_CHUNK_BYTES as u64,
        };
        self.step = Some(ReadStep::Collect(object));
        Ok(Next::Call(IoCall::Effect(Box::new(Effect::Job(collect)))))
    }

    fn collected(&mut self, object: GetObjectResult, result: IoResult) -> ReadNext {
        let DataCall::Download { offset, .. } = self.call else {
            return Err(IoError::Unfinished.into());
        };
        let bytes = match result.event()? {
            Event::Job(JobEvent::CollectedUpTo(Ok(Some(bytes)))) => bytes,
            Event::Job(JobEvent::CollectedUpTo(Ok(None))) => {
                return Err(CatalogError::Storage("a chunk exceeded its bound".into()));
            }
            Event::Job(JobEvent::CollectedUpTo(Err(error))) => {
                return Err(CatalogError::Storage(error.to_string()));
            }
            _ => return Err(crate::workflows::unexpected("JobEvent::CollectedUpTo")),
        };
        let eof = offset + bytes.len() as u64 >= object.info.size;
        let version = self
            .reported_version
            .or(object.resolved_version_id)
            .or(object.version_id)
            .map(|version| version.to_string());
        Ok(Next::Done(HostRpcResult::StorageChunk {
            bytes,
            eof,
            version,
        }))
    }
    /// Resolves `(admitted_pin, resolved_target)` so remote and local link reads preserve the
    /// admitted pin version on responses while reading bytes from the resolved target.
    #[cfg(test)]
    pub(super) fn prepare_read(&self) -> Result<(Target, Target), ContractError> {
        let raw = resolve(&self.run, self.call.address())?;
        Ok(remote::resolve_pin(&self.run, raw, self.node_id))
    }

    fn access_target(&mut self, target: Target) -> ReadNext {
        let access = ObjectAccessOperation::new(
            &creator_auth(&self.run),
            self.node_id,
            (&target.bucket, &target.key),
            Permission::READ,
        )
        .owned(target.owned);
        self.step = Some(ReadStep::Access(target));
        Ok(Next::Call(IoCall::child(access)))
    }

    fn head_pin(&mut self, pin: Target, target: Target) -> ReadNext {
        let head = HeadObjectOperation::new(HeadObjectInput {
            bucket: pin.bucket,
            key: pin.key,
            version_id: pin.version,
        });
        self.step = Some(ReadStep::PinHead(target));
        Ok(Next::Call(IoCall::child(head)))
    }
}

/// What a write stores: bytes or a stream the coordinator uploaded, or a copy of an object.
#[derive(Debug, PartialEq)]
pub enum WriteBody {
    Bytes(Vec<u8>),
    Stream {
        body: BackendStream<Result<Bytes, aruna_core::stream::StreamError>>,
        size: Option<u64>,
    },
    Copy(Target),
}

/// Converts a raw chunk buffer into `Bytes` for streaming into [`WriteBody::Stream`].
pub fn bytes_of(chunk: Vec<u8>) -> Bytes {
    Bytes::from(chunk)
}

/// Where an upload goes, resolved and checked before its chunks arrive.
pub fn upload_target(
    record: &WorkflowRunRecord,
    local: NodeId,
    address: &str,
) -> Result<Target, ContractError> {
    let target = resolve(record, address)?;
    if let Some(node) = target.remote(local) {
        return Err(ContractError::unsupported(format!(
            "uploads cannot target remote node {node}"
        )));
    }
    if target.version.is_some() || target.key.is_empty() || target.key.ends_with('/') {
        return Err(ContractError::invalid(format!(
            "{address} names no new object"
        )));
    }
    Ok(target)
}

/// Where a delivery goes: the path below the run's output prefix.
pub fn delivery_target(record: &WorkflowRunRecord, path: &str) -> Result<Target, ContractError> {
    let output = record.output.as_ref().ok_or_else(no_area)?;
    let folder = path.ends_with('/');
    let clean = path.trim_start_matches('/').trim_end_matches('/');
    check_path(clean)?;
    let prefix = output.prefix.trim_end_matches('/');
    let mut key = match prefix.is_empty() {
        true => clean.to_owned(),
        false => format!("{prefix}/{clean}"),
    };
    if folder {
        key.push('/');
    }
    Ok(Target {
        bucket: output.bucket.clone(),
        key,
        version: None,
        owned: false,
        node: None,
    })
}

/// Writes one object of a run as its creator: an upload's bytes into the area or a bucket the
/// creator may write, or a delivery that copies an output below the run's output prefix.
#[derive(Debug, PartialEq)]
pub struct WriteObjectOperation {
    run: WorkflowRunRecord,
    node_id: NodeId,
    routing: NodeRouting,
    target: Target,
    body: Option<WriteBody>,
    /// Original link pin that must pass READ before copying a resolved target.
    link_pin: Option<Target>,
    /// The path a delivery names, recorded with the run's outputs.
    delivered: Option<String>,
    /// A file that lies at the target already stays and is the one delivered.
    create_only: bool,
    source: Option<BucketInfo>,
    stream: Option<(
        BackendStream<Result<Bytes, aruna_core::stream::StreamError>>,
        u64,
    )>,
    /// The placement policies of the copied source, then all that the run holds with them.
    policies: Vec<PlacementPolicyRef>,
    /// The address of the link whose target is copied; a link is followed only once.
    linked: Option<String>,
    ids: IdMint,
    now_ms: u64,
    step: WriteStep,
}

#[derive(Debug, PartialEq)]
enum WriteStep {
    Target,
    /// What lies at the target; with the bucket when nothing was written yet.
    Existing(Option<Box<BucketInfo>>),
    PinRemote(Box<BucketInfo>),
    PinAccess(Box<(BucketInfo, Target)>),
    PinEncrypt(Box<(BucketInfo, Target)>),
    PinHead(Box<(BucketInfo, String)>),
    Source(Box<BucketInfo>),
    SourceEncryption(Box<BucketInfo>),
    Config(Box<BucketInfo>),
    Routing(Box<BucketInfo>, Option<u64>),
    Gate(Box<(BucketInfo, Option<u64>, RoutingSnapshot)>),
    Read(Box<PutParts>),
    /// The storage rules of the run, joined by those of a copied source.
    Rules(Box<PutParts>),
    /// Which node takes the name in a split bucket.
    Part(Box<PutParts>),
    /// The file goes to the node that coordinates its name.
    Forward,
    Put,
    Record(Box<UploadReceipt>),
    /// A copy whose source another node holds is read through that node.
    Remote(Box<PutParts>),
}

type PutParts = (
    BucketInfo,
    Option<u64>,
    RoutingSnapshot,
    Option<GateContext>,
);
type WriteNext = Result<Next<HostRpcResult>, CatalogError>;

impl Operation for WriteObjectOperation {
    type Output = HostRpcResult;
    type Error = CatalogError;

    fn stamp(&mut self, now_ms: u64) {
        self.now_ms = now_ms;
    }

    fn seed(&mut self, entropy: u128) {
        self.ids = IdMint::new(entropy);
    }

    fn first(&mut self) -> WriteNext {
        if let Some(node) = self.target.remote(self.node_id) {
            return Self::failed(ContractError::unsupported(format!(
                "writes cannot target remote node {node}"
            )));
        }
        self.step = WriteStep::Target;
        Ok(Next::Call(self.access(&self.target, Permission::WRITE)))
    }

    fn next(&mut self, result: IoResult) -> WriteNext {
        match std::mem::replace(&mut self.step, WriteStep::Put) {
            WriteStep::Target => {
                let address = address_of(&self.target.bucket, &self.target.key, None);
                let info = match bucket_answer(result) {
                    Ok(info) => info,
                    Err(error) => return Self::failed(refusal(error, &address)?),
                };
                // In a distributed bucket only the write knows whether this node holds the newest
                // version, so the file there is looked at after it.
                match self.create_only && info.distribution.is_none() {
                    true => self.head_target(Some(Box::new(info))),
                    false => self.start(info),
                }
            }
            WriteStep::Existing(info) => {
                match (result.child::<HeadObjectResult, HeadObjectError>()?, info) {
                    (Ok(head), _) => self.kept(&head),
                    (
                        Err(
                            HeadObjectError::NoSuchKey
                            | HeadObjectError::NoSuchVersion
                            | HeadObjectError::DeleteMarker,
                        ),
                        Some(info),
                    ) => self.start(*info),
                    (Err(error), _) => Err(CatalogError::Storage(error.to_string())),
                }
            }
            WriteStep::PinRemote(info) => match remote::read_answer(result)? {
                Ok(BaoReadOutput::Authorized) => self.check_source(*info),
                Ok(_) => Err(IoError::Unfinished.into()),
                Err(error) => Self::failed(error),
            },
            WriteStep::PinAccess(parts) => {
                let (info, pin) = *parts;
                let address = address_of(&pin.bucket, &pin.key, pin.version);
                match bucket_answer(result) {
                    Ok(_) if !self.run.protected && !pin.owned => {
                        let key = aruna_core::types::Key::from(pin.bucket.as_bytes().to_vec());
                        self.step = WriteStep::PinEncrypt(Box::new((info, pin)));
                        Ok(Next::Call(IoCall::Read(vec![(
                            aruna_core::keyspaces::BUCKET_ENCRYPTION_KEYSPACE,
                            key,
                        )])))
                    }
                    Ok(_) => self.head_pin(info, pin),
                    Err(error) => Self::failed(refusal(error, &address)?),
                }
            }
            WriteStep::PinEncrypt(parts) => {
                let (info, pin) = *parts;
                let row = result.value()?;
                let settings =
                    aruna_core::structs::storage::encryption::BucketEncryption::from_row(
                        row.as_deref(),
                    )
                    .map_err(|error| CatalogError::Storage(error.to_string()))?;
                if settings.is_encrypted() {
                    return Self::failed(denied(
                        "an unprotected run cannot copy from an encrypted bucket",
                    ));
                }
                self.head_pin(info, pin)
            }
            WriteStep::PinHead(parts) => {
                let (info, address) = *parts;
                match result.child::<HeadObjectResult, HeadObjectError>()? {
                    Ok(_) => self.check_source(info),
                    Err(
                        HeadObjectError::NoSuchKey
                        | HeadObjectError::NoSuchVersion
                        | HeadObjectError::DeleteMarker,
                    ) => Self::failed(not_found(format!("{address} does not exist"))),
                    Err(error) => Err(CatalogError::Storage(error.to_string())),
                }
            }
            WriteStep::Source(info) => {
                let Some(WriteBody::Copy(source)) = &self.body else {
                    return Err(IoError::Unfinished.into());
                };
                let address = (self.linked.clone())
                    .unwrap_or_else(|| address_of(&source.bucket, &source.key, source.version));
                match bucket_answer(result) {
                    Ok(source_info) => self.source = Some(source_info),
                    Err(error) => return Self::failed(refusal(error, &address)?),
                }
                if !self.run.protected && !source.owned {
                    let key = aruna_core::types::Key::from(source.bucket.as_bytes().to_vec());
                    self.step = WriteStep::SourceEncryption(info);
                    return Ok(Next::Call(IoCall::Read(vec![(
                        aruna_core::keyspaces::BUCKET_ENCRYPTION_KEYSPACE,
                        key,
                    )])));
                }
                self.config(*info)
            }
            WriteStep::SourceEncryption(info) => {
                let row = result.value()?;
                let settings =
                    aruna_core::structs::storage::encryption::BucketEncryption::from_row(
                        row.as_deref(),
                    )
                    .map_err(|error| CatalogError::Storage(error.to_string()))?;
                if settings.is_encrypted() {
                    return Self::failed(denied(
                        "an unprotected run cannot copy from an encrypted bucket",
                    ));
                }
                self.config(*info)
            }
            WriteStep::Config(info) => {
                let config = result.child::<RealmConfigDocument, GetConfigError>()?;
                let config = config.map_err(|error| CatalogError::Storage(error.to_string()))?;
                let ceiling = config.quota.effective_group_ceiling(&info.group_id);
                if let (
                    Some(limit),
                    Some(WriteBody::Stream {
                        size: Some(size), ..
                    }),
                ) = (ceiling, &self.body)
                    && *size > limit
                {
                    return Self::failed(ContractError::unsupported(format!(
                        "upload of {size} bytes exceeds the group quota of {limit} bytes"
                    )));
                }
                let rules = BucketRules::Named(self.target.bucket.clone());
                let routing = SnapshotOperation::new(&self.routing, info.group_id, rules);
                self.step = WriteStep::Routing(info, ceiling);
                Ok(Next::Call(IoCall::child(routing)))
            }
            WriteStep::Routing(info, ceiling) => {
                let routing = result.child::<RoutingSnapshot, RoutingInputsError>()?;
                let routing = routing.map_err(|error| CatalogError::Storage(error.to_string()))?;
                self.step = WriteStep::Gate(Box::new((*info, ceiling, routing)));
                let gate = GateOperation::new(self.run.realm_id, self.now_ms);
                Ok(Next::Call(IoCall::child(gate)))
            }
            WriteStep::Gate(parts) => {
                let (info, ceiling, routing) = *parts;
                let gate = result.child::<Option<GateContext>, GateContextError>()?;
                let gate = gate.map_err(|error| CatalogError::Storage(error.to_string()))?;
                let Some(WriteBody::Copy(source)) = &self.body else {
                    return self.read_rules((info, ceiling, routing, gate));
                };
                if let Some(node) = source.remote(self.node_id) {
                    let Some(read) = remote::read_call(&self.run, source, node, (false, None))
                    else {
                        let message = "an object on another node is copied by its exact version";
                        return Self::failed(ContractError::invalid(message));
                    };
                    self.step = WriteStep::Remote(Box::new((info, ceiling, routing, gate)));
                    return Ok(Next::Call(read));
                }
                let group_id = (self.source.as_ref())
                    .map(|source| source.group_id)
                    .ok_or(IoError::Unfinished)?;
                let get = GetObjectOperation::new(GetObjectInput {
                    bucket: source.bucket.clone(),
                    key: source.key.clone(),
                    version_id: source.version,
                    range: None,
                    group_id,
                    user_identity: self.run.created_by,
                    realm_id: self.run.realm_id,
                    node_id: self.node_id,
                })
                .with_disallow_encrypted(!self.run.protected && !source.owned);
                self.step = WriteStep::Read(Box::new((info, ceiling, routing, gate)));
                Ok(Next::Call(IoCall::child(get)))
            }
            WriteStep::Read(parts) => {
                let object = match result.child::<GetObjectResult, GetObjectError>()? {
                    Ok(object) => object,
                    Err(GetObjectError::NoSuchKey | GetObjectError::NoSuchVersion) => {
                        return Self::failed(not_found("the output to deliver does not exist"));
                    }
                    Err(GetObjectError::EncryptedDisallowed) => {
                        return Self::failed(denied(
                            "an unprotected run cannot copy from an encrypted bucket",
                        ));
                    }
                    Err(GetObjectError::Link(_)) if self.linked.is_some() => {
                        return Self::failed(link_chain(&self.source_name()));
                    }
                    // The target is checked like a source that the copy names itself.
                    Err(GetObjectError::Link(linked)) => {
                        self.linked = Some(self.source_name());
                        self.body = Some(WriteBody::Copy(link_target(&linked, &self.run)?));
                        self.policies = linked.source_policies;
                        return self.check_source(parts.0);
                    }
                    Err(error) => return Err(CatalogError::Storage(error.to_string())),
                };
                self.stream = Some((object.blob, object.info.size));
                self.policies.extend(object.source_policies);
                self.read_rules(*parts)
            }
            WriteStep::Rules(parts) => match rules_answer(result) {
                Err(CatalogError::StorageRules(reason)) => Self::failed(denied(reason)),
                rules => {
                    self.policies = rules?;
                    self.find_part(*parts)
                }
            },
            WriteStep::Part(parts) => match result.child::<Option<MemberTarget>, GuardError>()? {
                Ok(None) => self.put(*parts),
                Ok(Some(there)) => self.forward(&parts.0, there),
                Err(error) => {
                    let address = address_of(&self.target.bucket, &self.target.key, None);
                    Self::failed(forward::refused(MemberRefusal::Route(error), &address))
                }
            },
            WriteStep::Forward => {
                type Answer = Result<StoredFile, ContractError>;
                match result.child::<Answer, CatalogError>()?? {
                    Ok(file) => self.record(file),
                    Err(error) => Self::failed(error),
                }
            }
            WriteStep::Remote(parts) => match self.copy_answer(result)? {
                Ok(BaoReadOutput::Stream {
                    blob,
                    size,
                    policies,
                    ..
                }) => {
                    self.stream = Some((blob, size));
                    self.policies.extend(policies);
                    self.read_rules(*parts)
                }
                Ok(BaoReadOutput::Metadata { .. } | BaoReadOutput::Authorized) => {
                    Err(IoError::Unfinished.into())
                }
                Err(error) => Self::failed(error),
            },
            WriteStep::Put => {
                let put = result.child::<PutObjectResult, PutObjectError>()?;
                match put {
                    Ok(put) => self.written(put),
                    Err(PutObjectError::ObjectExists) if self.create_only => self.head_target(None),
                    Err(error) => Self::failed(put_failure(error)),
                }
            }
            WriteStep::Record(receipt) => {
                changed(result)?;
                Ok(Next::Done(HostRpcResult::Delivered {
                    location: receipt.address,
                }))
            }
        }
    }
}

impl WriteObjectOperation {
    pub fn new(
        (run, node_id): (WorkflowRunRecord, NodeId),
        routing: NodeRouting,
        target: Target,
        body: WriteBody,
    ) -> Self {
        let (body, link_pin) = match body {
            WriteBody::Copy(source) => {
                let (pin, resolved) = remote::resolve_pin(&run, source, node_id);
                let link_pin = remote::is_link_alias(&pin, &resolved, node_id).then_some(pin);
                (WriteBody::Copy(resolved), link_pin)
            }
            other => (other, None),
        };
        Self {
            run,
            node_id,
            routing,
            target,
            body: Some(body),
            link_pin,
            delivered: None,
            create_only: false,
            source: None,
            stream: None,
            policies: Vec::new(),
            linked: None,
            ids: IdMint::default(),
            now_ms: 0,
            step: WriteStep::Target,
        }
    }

    /// Records the written object as the delivered output `path` of the run.
    pub fn delivery(mut self, path: impl Into<String>) -> Self {
        self.delivered = Some(path.into());
        self
    }

    /// Keeps a file that lies at the target already, instead of a new version over it.
    pub fn create_only(mut self, create_only: bool) -> Self {
        self.create_only = create_only;
        self
    }

    fn failed(error: ContractError) -> WriteNext {
        Ok(Next::Done(HostRpcResult::Failed(error)))
    }

    #[cfg(test)]
    pub(super) fn looks_first(&self) -> bool {
        matches!(self.step, WriteStep::Existing(_))
    }

    fn start(&mut self, info: BucketInfo) -> WriteNext {
        match self.link_pin.take() {
            Some(pin) => self.check_pin(info, pin),
            None => self.check_source(info),
        }
    }

    fn head_target(&mut self, info: Option<Box<BucketInfo>>) -> WriteNext {
        let head = HeadObjectOperation::new(HeadObjectInput {
            bucket: self.target.bucket.clone(),
            key: self.target.key.clone(),
            version_id: None,
        });
        self.step = WriteStep::Existing(info);
        Ok(Next::Call(IoCall::child(head)))
    }

    fn check_pin(&mut self, info: BucketInfo, pin: Target) -> WriteNext {
        if let Some(holder) = pin.remote(self.node_id) {
            let Some(check) = remote::link_check(&self.run, holder, &pin) else {
                let message = "an object on another node is copied by its exact version";
                return Self::failed(ContractError::invalid(message));
            };
            self.step = WriteStep::PinRemote(Box::new(info));
            return Ok(Next::Call(check));
        }
        let call = self.access(&pin, Permission::READ);
        self.step = WriteStep::PinAccess(Box::new((info, pin)));
        Ok(Next::Call(call))
    }

    fn head_pin(&mut self, info: BucketInfo, pin: Target) -> WriteNext {
        let address = address_of(&pin.bucket, &pin.key, pin.version);
        let head = HeadObjectOperation::new(HeadObjectInput {
            bucket: pin.bucket,
            key: pin.key,
            version_id: pin.version,
        });
        self.step = WriteStep::PinHead(Box::new((info, address)));
        Ok(Next::Call(IoCall::child(head)))
    }

    fn check_source(&mut self, info: BucketInfo) -> WriteNext {
        match &self.body {
            // The holder authorizes the creator's read of its own copy.
            Some(WriteBody::Copy(source)) if source.remote(self.node_id).is_some() => {
                self.config(info)
            }
            Some(WriteBody::Copy(source)) => {
                let call = self.access(source, Permission::READ);
                self.step = WriteStep::Source(Box::new(info));
                Ok(Next::Call(call))
            }
            _ => self.config(info),
        }
    }

    /// A restricted creator's write is checked also in the run's own area, which its paths may
    /// not cover, like the staging folder below an output prefix granted exactly.
    fn access(&self, target: &Target, permission: Permission) -> IoCall {
        let checked = permission == Permission::WRITE && self.run.path_restrictions.is_some();
        IoCall::child(
            ObjectAccessOperation::new(
                &creator_auth(&self.run),
                self.node_id,
                (&target.bucket, &target.key),
                permission,
            )
            .owned(target.owned && !checked),
        )
    }

    fn config(&mut self, info: BucketInfo) -> WriteNext {
        self.step = WriteStep::Config(Box::new(info));
        let read = GetConfigOperation::new(self.run.realm_id);
        Ok(Next::Call(IoCall::child(read)))
    }

    /// The address of the object or link a copy reads; empty for other bytes.
    fn source_name(&self) -> String {
        match (&self.linked, &self.body) {
            (Some(link), _) => link.clone(),
            (None, Some(WriteBody::Copy(source))) => address_of(&source.bucket, &source.key, None),
            _ => String::new(),
        }
    }

    fn copy_answer(
        &self,
        result: IoResult,
    ) -> Result<Result<BaoReadOutput, ContractError>, CatalogError> {
        remote::file_answer(result, self.run.node_id, &self.source_name())
    }

    /// Adds the rules of a copied source to the run and reads all the run holds, which every
    /// file it writes takes over.
    fn read_rules(&mut self, parts: PutParts) -> WriteNext {
        let name = format!("the file {}", self.source_name());
        let file = (name, std::mem::take(&mut self.policies));
        self.step = WriteStep::Rules(Box::new(parts));
        let read = AddRulesOperation::new(&self.run, vec![file]);
        Ok(Next::Call(IoCall::child(read)))
    }

    /// Asks who takes the name in a split bucket. The own area of a run lies here, and a run that
    /// asks no other node writes only here.
    fn find_part(&mut self, parts: PutParts) -> WriteNext {
        let split = parts.0.distribution.as_ref();
        let split = split.filter(|_| !self.target.owned && remote::reads_parts(&self.run));
        let Some(split) = split else {
            return self.put(parts);
        };
        let ask = WriteTargetOperation::new(split, &self.target.key, false, false);
        self.step = WriteStep::Part(Box::new(parts));
        Ok(Next::Call(IoCall::child(ask)))
    }

    fn forward(&mut self, info: &BucketInfo, there: MemberTarget) -> WriteNext {
        let (policies, body) = (std::mem::take(&mut self.policies), self.file_body()?);
        let place = (info.group_id, &self.target);
        let send = ForwardFileOperation::new(&self.run, place, there, policies, body);
        self.step = WriteStep::Forward;
        Ok(Next::Call(IoCall::child(
            send.create_only(self.create_only),
        )))
    }

    fn file_body(&mut self) -> Result<FileBody, CatalogError> {
        Ok(match self.body.take().ok_or(IoError::Unfinished)? {
            WriteBody::Bytes(bytes) => {
                let length = bytes.len() as u64;
                (BackendStream::once(Bytes::from(bytes)), Some(length))
            }
            WriteBody::Stream { body, size } => (body, size),
            WriteBody::Copy(_) => {
                let (stream, length) = self.stream.take().ok_or(IoError::Unfinished)?;
                (stream, Some(length))
            }
        })
    }

    fn put(&mut self, (info, ceiling, routing, gate): PutParts) -> WriteNext {
        let (body, length) = self.file_body()?;
        // A version in a distributed bucket carries the mark of its set.
        let hint = info.distribution.as_ref().map(DistributionBinding::hint);
        let version = mint_version(self.ids.mint(self.now_ms), hint);
        let mut put = PutObjectOperation::new(PutObjectConfig {
            user_id: self.run.created_by,
            group_id: info.group_id,
            realm_id: self.run.realm_id,
            node_id: self.node_id,
            request: PutObjectInput {
                bucket: self.target.bucket.clone(),
                key: self.target.key.clone(),
                content_length: length,
                body: Some(body),
            },
            expected_checksums: Vec::new(),
            checksum_type: None,
            exists: false,
            version_source: None,
            preassigned_version_id: Some(version),
            quota_ceiling: ceiling,
            routing,
        })
        .with_restrictions(self.run.path_restrictions.clone())
        .with_inherited_policies(std::mem::take(&mut self.policies))
        .with_version_origin(Some(run_origin(&self.run)));
        if self.target.owned || is_run_area(&self.target.key) {
            put = put.without_journal();
        }
        if let Some(gate) = gate {
            put = put.with_gate(gate);
        }
        if self.create_only {
            put = put.create_only();
        }
        self.step = WriteStep::Put;
        Ok(Next::Call(IoCall::child(put)))
    }

    fn written(&mut self, put: PutObjectResult) -> WriteNext {
        let size = put.location.blob_size;
        self.record(self.stored(put.version_id, size, Some(&put.location), true))
    }

    /// The file that lay at the target is delivered, but the run did not make it.
    fn kept(&mut self, head: &HeadObjectResult) -> WriteNext {
        let version = head.resolved_version_id.or(head.version_id);
        let version =
            version.ok_or_else(|| CatalogError::Storage("a file has no version".into()))?;
        let size = source_length(head).unwrap_or_default();
        self.record(self.stored(version, size, head.location.as_ref(), false))
    }

    /// A file of this node.
    fn stored(
        &self,
        version: Ulid,
        size: u64,
        location: Option<&BackendLocation>,
        made: bool,
    ) -> StoredFile {
        let blake3 = location.and_then(BackendLocation::get_blake3);
        StoredFile {
            node: self.node_id,
            version,
            size,
            sha256: location.and_then(sha256_of),
            blake3: blake3.map(hex::encode),
            made,
        }
    }

    fn record(&mut self, stored: StoredFile) -> WriteNext {
        let version = (!self.target.key.ends_with('/')).then_some(stored.version);
        let receipt = UploadReceipt {
            address: address_of(&self.target.bucket, &self.target.key, version),
            size: stored.size,
            version: version.map(|v| v.to_string()),
            sha256: stored.sha256,
        };
        let Some(path) = self.delivered.clone() else {
            return Ok(Next::Done(HostRpcResult::UploadAck {
                seq: 0,
                receipt: Some(receipt),
            }));
        };
        let origin = stored.made.then(|| RunOrigin {
            bucket: self.target.bucket.clone(),
            key: self.target.key.clone(),
            version_id: stored.version.to_string(),
        });
        let file = RunFile {
            name: path,
            bucket: Some(self.target.bucket.clone()),
            key: Some(self.target.key.clone()),
            version_id: Some(stored.version.to_string()),
            node_id: Some(stored.node),
            size: Some(stored.size),
            digest: stored.blake3,
        };
        let change = RunChange::Delivered { file, origin };
        self.step = WriteStep::Record(Box::new(receipt));
        Ok(Next::Call(start_call(
            self.run.run_id,
            Some(self.run.attempts),
            vec![change],
        )))
    }
}

/// Why this node did not store a file. Only what waiting may change is a fault of the host.
fn put_failure(error: PutObjectError) -> ContractError {
    match error {
        PutObjectError::IncompleteBody => {
            ContractError::invalid("upload size did not match declared length")
        }
        PutObjectError::QuotaExceeded { .. }
        | PutObjectError::RoutingFailed(_)
        | PutObjectError::Unmapped
        | PutObjectError::BlobWriteFailed(BlobError::KeyTooLong)
        | PutObjectError::PolicyGate(
            PolicyGateError::Denied { .. }
            | PolicyGateError::ForeignPolicy { .. }
            | PolicyGateError::NoSubject,
        ) => ContractError::unsupported(error.to_string()),
        error => ContractError::internal(error.to_string()),
    }
}

/// The file at the target of a write, as the node that keeps it tells it.
#[derive(Debug, PartialEq)]
pub(super) struct StoredFile {
    pub node: NodeId,
    pub version: Ulid,
    pub size: u64,
    pub sha256: Option<String>,
    pub blake3: Option<String>,
    /// The write made it; else it lay there before and stayed.
    pub made: bool,
}

/// What each file that a run writes names as its origin.
pub(super) fn run_origin(run: &WorkflowRunRecord) -> VersionOrigin {
    VersionOrigin::Job {
        run_id: run.run_id,
        started_by: Some(run.created_by),
    }
}

/// The file a link leads to, which its reader needs rights for as for any other file.
fn link_target(linked: &LinkedVersion, run: &WorkflowRunRecord) -> Result<Target, CatalogError> {
    let LinkTarget { arn, .. } = LinkTarget::of(&linked.source, run.realm_id)
        .ok_or_else(|| CatalogError::Storage("the link record is malformed".into()))?;
    Ok(Target {
        bucket: arn.bucket,
        key: arn.key,
        version: Some(arn.version),
        owned: false,
        node: Some(arn.node_id),
    })
}

fn link_chain(address: &str) -> ContractError {
    ContractError::unsupported(format!("{address} is a link to another link"))
}

fn denied(message: impl Into<String>) -> ContractError {
    ContractError::Denied {
        message: message.into(),
    }
}

fn not_found(message: impl Into<String>) -> ContractError {
    ContractError::NotFound {
        message: message.into(),
    }
}

fn no_area() -> ContractError {
    ContractError::unsupported("the run names no output bucket to keep its task files in")
}

/// A key as a folder prefix: empty, or ending in `/`.
fn folder(key: &str) -> String {
    match key.is_empty() || key.ends_with('/') {
        true => key.to_owned(),
        false => format!("{key}/"),
    }
}

fn sha256_of(location: &BackendLocation) -> Option<String> {
    location.hashes.get(HASH_SHA256).map(hex::encode)
}

#[cfg(test)]
mod tests {
    use super::*;
    use aruna_core::errors::StorageError;
    use aruna_core::structs::storage::blob::BackendRef;
    use aruna_core::structs::storage::routing::RoutingError;

    // A run waits only for what may pass by itself, never for a storage that is full.
    #[test]
    fn names_local_failure() {
        let full = RoutingError::BackendFull(BackendRef::Group(Ulid(1)));
        for (error, waits) in [
            (PutObjectError::RoutingFailed(full), false),
            (PutObjectError::QuotaExceeded { limit: 1, usage: 2 }, false),
            (PolicyGateError::NoSubject.into(), false),
            (PolicyGateError::Drift.into(), true),
            (PutObjectError::UsageRebuilding, true),
            (StorageError::TransactionConflict.into(), true),
        ] {
            let text = error.to_string();
            let is_fault = matches!(put_failure(error), ContractError::Internal { .. });
            assert_eq!(is_fault, waits, "{text}");
        }
    }
}
