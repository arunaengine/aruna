//! Reads of a run's objects that another node holds, like task outputs in its run area there:
//! a stat or a chunk of the exact version, read through the holder, which authorizes the creator.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::{BTreeMap, HashMap, VecDeque};
use std::ops::Range;

use aruna_core::bucket_read::{GetBucketError, GetBucketOperation};
use aruna_core::calls::{IoCall, IoError, IoResult, Next};
use aruna_core::effects::Effect;
use aruna_core::events::Event;
use aruna_core::id::NodeId;
use aruna_core::jobs::{JobEffect, JobEvent};
use aruna_core::keyspaces::BUCKET_ENCRYPTION_KEYSPACE;
use aruna_core::operation::Operation;
use aruna_core::outbound::RangeEntry;
use aruna_core::replication_protocol::{
    BaoReadRefusal, BaoReadRequest, BaoReadTarget, LocationSummary, LocationSummaryRequest,
};
use aruna_core::stream::{BackendStream, StreamError};
use aruna_core::structs::checksum::HASH_SHA256;
use aruna_core::structs::execution::job::input::{CapturedInput, InputContent, InputSource};
use aruna_core::structs::execution::workflow_run::WorkflowRunRecord;
use aruna_core::structs::identity::auth::{AuthContext, Permission};
use aruna_core::structs::identity::realm::RealmId;
use aruna_core::structs::storage::blob::BucketInfo;
use aruna_core::structs::storage::distribution::DistributionBinding;
use aruna_core::structs::storage::distribution::delegation::session_credential;
use aruna_core::structs::storage::distribution::route::ReadRoute;
use aruna_core::structs::storage::encryption::BucketEncryption;
use aruna_core::structs::storage::replication::VersionedObjectArn;
use aruna_core::types::{GroupId, Key};
use aruna_ops_data::distribution::guard::GuardError;
use aruna_ops_data::distribution::routing::{current_coordinator, route_read};
use aruna_ops_data::replication::bao_read::{BaoReadError, BaoReadOutput};
use aruna_ops_data::replication::locations::LocationSummaryError;
use aruna_ops_data::replication::locations::remote::RemoteLocationOperation;
use aruna_ops_data::replication::managed_read::ManagedReadOperation;
use aruna_ops_data::s3::object::head::{
    HeadObjectError, HeadObjectInput, HeadObjectOperation, HeadObjectResult,
};
use aruna_ops_data::s3::object::pages::{
    ListRequest, ObjectPage, ObjectPageOperation, PageError, PageNode,
};
use aruna_ops_data::s3::object::range_list::{DelegatedCaller, MemberAccess};
use aruna_ops_identity::placement::policy::gate::PolicyGateError;
use aruna_workflow_contract::host::{ListEntry, StorageEntry};
use aruna_workflow_contract::{ContractError, DATA_CHUNK_BYTES, HostRpcResult};
use bytes::Bytes;
use ulid::Ulid;

use super::creator_auth;
use super::data::{DataCall, ObjectAccessOperation, Target, address_of, bucket_answer};
use super::rules::{AddRulesOperation, refusal, rules_answer};
use super::run::call_failure;
use crate::workflows::CatalogError;

/// Answers a stat or a chunk read of an object another node holds; a listing there is refused.
#[derive(Debug, PartialEq)]
pub struct RemoteReadOperation {
    run: WorkflowRunRecord,
    target: Target,
    /// Original link pin that must pass READ before reading a resolved target.
    link_pin: Option<Target>,
    /// Requested directory `(holder, bucket, key)` kept before resolving precaptured markers.
    dir_target: Option<(NodeId, String, String)>,
    /// Admitted version of the requested address (preserves link version across multi-chunk reads).
    reported_version: Option<Ulid>,
    node: NodeId,
    call: DataCall,
    size: u64,
    step: RemoteStep,
}

type RemoteNext = Result<Next<HostRpcResult>, CatalogError>;
type ChunkStream = BackendStream<Result<Bytes, StreamError>>;

impl RemoteReadOperation {
    pub fn new(run: WorkflowRunRecord, target: Target, node: NodeId, call: DataCall) -> Self {
        let pinned = pin_directory_child(&run, target, run.node_id);
        let (pin, target) = resolve_pin(&run, pinned.clone(), run.node_id);
        let is_alias = is_link_alias(&pin, &target, run.node_id);
        // A resolved standalone file or link takes precedence over folder fallback on unversioned
        // Stat, while explicit trailing-slash directory markers stay on the folder auth path.
        let dir_target = match &call {
            DataCall::List { .. } => Some((
                pinned.node.unwrap_or(node),
                pinned.bucket.clone(),
                pinned.key.clone(),
            )),
            DataCall::Stat { .. }
                if pinned.version.is_none()
                    && (pinned.key.ends_with('/') || pin.version.is_none()) =>
            {
                Some((
                    pinned.node.unwrap_or(node),
                    pinned.bucket.clone(),
                    pinned.key.clone(),
                ))
            }
            _ => None,
        };
        let reported_version = pin.version;
        // Keep `link_pin` whenever `is_alias` is true; folder Stat returns early if checks exist.
        let link_pin = is_alias.then_some(pin);
        let node = target.node.unwrap_or(node);
        Self {
            run,
            target,
            link_pin,
            dir_target,
            reported_version,
            node,
            call,
            size: 0,
            step: RemoteStep::Head,
        }
    }
}

impl Operation for RemoteReadOperation {
    type Output = HostRpcResult;
    type Error = CatalogError;

    fn first(&mut self) -> RemoteNext {
        if matches!(self.call, DataCall::List { .. }) {
            let Some((holder, bucket, key)) = self.dir_target.clone() else {
                return Err(IoError::Unfinished.into());
            };
            let checks = remote_dir_checks(&self.run, holder, &bucket, &key);
            // Of a folder above a captured one only that part is known here.
            let whole = has_captured_dir(&self.run, self.run.node_id, holder, &bucket, &key);
            if checks.is_empty() || !whole {
                return Self::failed(ContractError::unsupported(format!(
                    "a folder on node {holder} is not listed from here"
                )));
            }
            return self.next_dir_auth(AuthDir {
                stat: false,
                holder,
                bucket,
                pending: checks.into(),
                checking: None,
                allowed: BTreeMap::new(),
                any_allowed: false,
            });
        }
        if matches!(self.call, DataCall::Stat { .. })
            && let Some((holder, bucket, key)) = self.dir_target.clone()
        {
            let checks = remote_dir_checks(&self.run, holder, &bucket, &key);
            if !checks.is_empty() {
                return self.next_dir_auth(AuthDir {
                    stat: true,
                    holder,
                    bucket,
                    pending: checks.into(),
                    checking: None,
                    allowed: BTreeMap::new(),
                    any_allowed: false,
                });
            }
        }
        if let Some(pin) = self.link_pin.clone() {
            let holder = pin.node.unwrap_or(self.run.node_id);
            if holder == self.run.node_id {
                let access = ObjectAccessOperation::new(
                    &creator_auth(&self.run),
                    self.run.node_id,
                    (&pin.bucket, &pin.key),
                    Permission::READ,
                )
                .owned(pin.owned);
                self.step = RemoteStep::PinCheck(PinPhase::LocalAccess(pin));
                return Ok(Next::Call(IoCall::child(access)));
            }
            let Some(check) = link_check(&self.run, holder, &pin) else {
                return Self::failed(ContractError::invalid(
                    "an object on another node is read by its exact version",
                ));
            };
            self.step = RemoteStep::PinCheck(PinPhase::Remote);
            return Ok(Next::Call(check));
        }
        self.start_head()
    }

    fn next(&mut self, result: IoResult) -> RemoteNext {
        match std::mem::replace(&mut self.step, RemoteStep::Head) {
            RemoteStep::PinCheck(PinPhase::Remote) => self.pin_authorized(result),
            RemoteStep::PinCheck(PinPhase::LocalAccess(pin)) => self.pin_access(pin, result),
            RemoteStep::PinCheck(PinPhase::LocalEncrypt(pin)) => self.pin_encryption(pin, result),
            RemoteStep::PinCheck(PinPhase::LocalHead) => self.pin_exists(result),
            RemoteStep::Head => match file_answer(result, self.run.node_id, self.call.address())? {
                Ok(BaoReadOutput::Metadata {
                    size,
                    hashes,
                    policies,
                    ..
                }) => {
                    // The rules of a file choose the saved results that a task may take.
                    let file = (format!("the file {}", self.call.address()), policies);
                    let Some(add) = AddRulesOperation::before(&self.run, vec![file]) else {
                        return self.headed(size, &hashes);
                    };
                    self.step = RemoteStep::Stated(size, hashes);
                    Ok(Next::Call(add))
                }
                Ok(_) => Err(IoError::Unfinished.into()),
                Err(error) => Self::failed(error),
            },
            RemoteStep::Stated(size, hashes) => {
                self.run.storage_rules = rules_answer(result)?;
                self.headed(size, &hashes)
            }
            RemoteStep::Read => self.receive_chunk(result),
            RemoteStep::Rules(blob) => {
                rules_answer(result)?;
                self.collect_chunk(blob)
            }
            RemoteStep::Collect => self.answer_chunk(result),
            RemoteStep::AuthList(state) => self.check_entry(*state, result),
        }
    }
}

impl RemoteReadOperation {
    fn start_head(&mut self) -> RemoteNext {
        let Some(head) = run_read(&self.run, self.node, self.target.clone(), (true, None)) else {
            return Self::failed(ContractError::invalid(
                "an object on another node is read by its exact version",
            ));
        };
        self.step = RemoteStep::Head;
        Ok(Next::Call(head))
    }

    fn head_pin(&mut self, pin: Target) -> RemoteNext {
        let head = HeadObjectOperation::new(HeadObjectInput {
            bucket: pin.bucket,
            key: pin.key,
            version_id: pin.version,
        });
        self.step = RemoteStep::PinCheck(PinPhase::LocalHead);
        Ok(Next::Call(IoCall::child(head)))
    }

    /// Reads the target once its holder authorized READ on the link pin; a stat of a pin the
    /// holder does not find answers no entry.
    fn pin_authorized(&mut self, result: IoResult) -> RemoteNext {
        match result.child::<BaoReadOutput, BaoReadError>()? {
            Ok(BaoReadOutput::Authorized) => self.start_head(),
            Ok(_) => Err(IoError::Unfinished.into()),
            Err(BaoReadError::Refused(BaoReadRefusal::NotFound))
                if matches!(self.call, DataCall::Stat { .. }) =>
            {
                Ok(Next::Done(HostRpcResult::StorageStat { entry: None }))
            }
            Err(BaoReadError::Refused(refusal)) => Self::failed(refusal_error(refusal)),
            Err(error) => Self::failed(ContractError::internal(error.to_string())),
        }
    }

    /// With READ on a local link pin, reads its bucket's encryption unless the run is protected
    /// or owns the pin, then heads the pin. A stat that finds no pin answers no entry.
    fn pin_access(&mut self, pin: Target, result: IoResult) -> RemoteNext {
        match bucket_answer(result) {
            Ok(_) if !self.run.protected && !pin.owned => {
                let key = Key::from(pin.bucket.as_bytes().to_vec());
                self.step = RemoteStep::PinCheck(PinPhase::LocalEncrypt(pin));
                Ok(Next::Call(IoCall::Read(vec![(
                    BUCKET_ENCRYPTION_KEYSPACE,
                    key,
                )])))
            }
            Ok(_) => self.head_pin(pin),
            Err(CatalogError::NotFound) if matches!(self.call, DataCall::Stat { .. }) => {
                Ok(Next::Done(HostRpcResult::StorageStat { entry: None }))
            }
            Err(error) => Self::failed(super::data::refusal(error, self.call.address())?),
        }
    }

    /// Refuses an encrypted input to an unprotected run; else heads the pin.
    fn pin_encryption(&mut self, pin: Target, result: IoResult) -> RemoteNext {
        let row = result.value()?;
        let settings = BucketEncryption::from_row(row.as_deref())
            .map_err(|error| CatalogError::Storage(error.to_string()))?;
        if settings.is_encrypted() {
            Self::failed(ContractError::Denied {
                message: "encrypted inputs require a protected workflow run".into(),
            })
        } else {
            self.head_pin(pin)
        }
    }

    /// Reads the target once the local link pin exists; a stat of a missing pin answers no
    /// entry.
    fn pin_exists(&mut self, result: IoResult) -> RemoteNext {
        match result.child::<HeadObjectResult, HeadObjectError>()? {
            Ok(_) => self.start_head(),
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
            ) => Self::failed(ContractError::NotFound {
                message: format!("{} does not exist", self.call.address()),
            }),
            Err(error) => Err(CatalogError::Storage(error.to_string())),
        }
    }

    fn failed(error: ContractError) -> RemoteNext {
        Ok(Next::Done(HostRpcResult::Failed(error)))
    }

    fn version(&self) -> Option<String> {
        self.reported_version
            .or(self.target.version)
            .map(|version| version.to_string())
    }

    fn headed(&mut self, size: u64, hashes: &HashMap<String, Vec<u8>>) -> RemoteNext {
        self.size = size;
        let offset = match self.call {
            DataCall::Stat { .. } => {
                let entry = StorageEntry {
                    directory: false,
                    size,
                    modified_ms: None,
                    version: self.version(),
                    sha256: hashes.get(HASH_SHA256).map(hex::encode),
                    aruna_id: None,
                    endpoints: Vec::new(),
                };
                return Ok(Next::Done(HostRpcResult::StorageStat {
                    entry: Some(entry),
                }));
            }
            DataCall::Download { offset, .. } => offset,
            DataCall::List { .. } => return Err(IoError::Unfinished.into()),
        };
        if offset >= size {
            return Ok(Next::Done(HostRpcResult::StorageChunk {
                bytes: Vec::new(),
                eof: true,
                version: self.version(),
            }));
        }
        let end = size.min(offset.saturating_add(DATA_CHUNK_BYTES as u64));
        let read = read_call(
            &self.run,
            &self.target,
            self.node,
            (false, Some(offset..end)),
        );
        self.step = RemoteStep::Read;
        Ok(Next::Call(read.ok_or(IoError::Unfinished)?))
    }

    /// Takes the chunk the holder streams back once the run holds the storage rules of the file.
    fn receive_chunk(&mut self, result: IoResult) -> RemoteNext {
        let address = self.call.address();
        match file_answer(result, self.run.node_id, address)? {
            Ok(BaoReadOutput::Stream { blob, policies, .. }) => {
                let file = (format!("the file {address}"), policies);
                let Some(add) = AddRulesOperation::before(&self.run, vec![file]) else {
                    return self.collect_chunk(blob);
                };
                self.step = RemoteStep::Rules(blob);
                Ok(Next::Call(add))
            }
            Ok(BaoReadOutput::Metadata { .. } | BaoReadOutput::Authorized) => {
                Err(IoError::Unfinished.into())
            }
            Err(error) => Self::failed(error),
        }
    }

    fn collect_chunk(&mut self, stream: ChunkStream) -> RemoteNext {
        let limit = DATA_CHUNK_BYTES as u64;
        self.step = RemoteStep::Collect;
        let collect = JobEffect::CollectUpTo { stream, limit };
        Ok(Next::Call(IoCall::Effect(Box::new(Effect::Job(collect)))))
    }

    /// Answers the collected chunk; it ends the object when it reaches the object's size.
    fn answer_chunk(&mut self, result: IoResult) -> RemoteNext {
        let DataCall::Download { offset, .. } = self.call else {
            return Err(IoError::Unfinished.into());
        };
        let bytes = match result.event()? {
            Event::Job(JobEvent::CollectedUpTo(Ok(Some(bytes)))) => bytes,
            Event::Job(JobEvent::CollectedUpTo(other)) => {
                let message = format!("a remote chunk was not read: {other:?}");
                return Err(CatalogError::Storage(message));
            }
            _ => return Err(crate::workflows::unexpected("JobEvent::CollectedUpTo")),
        };
        let eof = offset + bytes.len() as u64 >= self.size;
        Ok(Next::Done(HostRpcResult::StorageChunk {
            bytes,
            eof,
            version: self.version(),
        }))
    }

    fn next_dir_auth(&mut self, mut state: AuthDir) -> RemoteNext {
        if let Some((key, version, entry)) = state.pending.pop_front() {
            let pin = Target {
                bucket: state.bucket.clone(),
                key,
                version: Some(version),
                owned: false,
                node: Some(state.holder),
            };
            let resolved = resolve_precaptured(&self.run, pin.clone(), self.run.node_id);
            let is_alias = is_link_alias(&pin, &resolved, self.run.node_id);
            // Check READ on the original pin at its holder before accepting any link target.
            let (call, phase) = match is_alias {
                true => (
                    link_check(&self.run, state.holder, &pin).ok_or(IoError::Unfinished)?,
                    CheckPhase::LinkPin,
                ),
                false => (
                    run_read(&self.run, state.holder, pin, (true, None))
                        .ok_or(IoError::Unfinished)?,
                    CheckPhase::Remote,
                ),
            };
            state.checking = Some(DirCheck {
                entry,
                follow_up: is_alias.then_some(resolved),
                phase,
            });
            self.step = RemoteStep::AuthList(Box::new(state));
            return Ok(Next::Call(call));
        }
        if state.stat {
            return Ok(Next::Done(HostRpcResult::StorageStat {
                entry: state.any_allowed.then(super::data::folder_entry),
            }));
        }
        if !state.any_allowed {
            return Self::failed(ContractError::Denied {
                message: "the holder refused access to the folder".into(),
            });
        }
        let entries = state
            .allowed
            .into_iter()
            .map(|(name, directory)| ListEntry { name, directory })
            .collect();
        Ok(Next::Done(HostRpcResult::StorageList { entries }))
    }

    /// Applies one access check of a folder entry: its link pin, then the link target at its
    /// holder or here. A denied entry is left out.
    fn check_entry(&mut self, mut state: AuthDir, result: IoResult) -> RemoteNext {
        let check = state.checking.take().ok_or(IoError::Unfinished)?;
        match check.phase {
            CheckPhase::LinkPin => match result.child::<BaoReadOutput, BaoReadError>()? {
                Ok(BaoReadOutput::Authorized) => {
                    self.follow_entry(state, check.entry, check.follow_up)
                }
                Ok(_) => Err(IoError::Unfinished.into()),
                Err(BaoReadError::Refused(BaoReadRefusal::ReadDenied)) => self.next_dir_auth(state),
                Err(BaoReadError::Refused(refusal)) => Self::failed(refusal_error(refusal)),
                Err(error) => Self::failed(ContractError::internal(error.to_string())),
            },
            CheckPhase::Remote => match result.child::<BaoReadOutput, BaoReadError>()? {
                Ok(BaoReadOutput::Metadata { .. }) | Ok(BaoReadOutput::Stream { .. }) => {
                    self.follow_entry(state, check.entry, check.follow_up)
                }
                Ok(BaoReadOutput::Authorized) => Err(IoError::Unfinished.into()),
                Err(BaoReadError::Refused(BaoReadRefusal::ReadDenied)) => self.next_dir_auth(state),
                Err(BaoReadError::Refused(refusal)) => Self::failed(refusal_error(refusal)),
                Err(error) => Self::failed(ContractError::internal(error.to_string())),
            },
            CheckPhase::LocalAccess(target) => {
                self.entry_access(state, check.entry, target, result)
            }
            CheckPhase::LocalEncrypt(target) => {
                let row = result.value()?;
                let settings = BucketEncryption::from_row(row.as_deref())
                    .map_err(|error| CatalogError::Storage(error.to_string()))?;
                if settings.is_encrypted() {
                    self.next_dir_auth(state)
                } else {
                    self.head_local(state, check.entry, target)
                }
            }
            CheckPhase::LocalHead => match result.child::<HeadObjectResult, HeadObjectError>()? {
                Ok(_) => self.accept_entry(state, check.entry),
                Err(
                    HeadObjectError::NoSuchKey
                    | HeadObjectError::NoSuchVersion
                    | HeadObjectError::DeleteMarker,
                ) => Self::failed(ContractError::NotFound {
                    message: "the link target does not exist".into(),
                }),
                Err(error) => Err(CatalogError::Storage(error.to_string())),
            },
        }
    }

    /// Checks the link target of an entry next, or accepts an entry without one.
    fn follow_entry(
        &mut self,
        state: AuthDir,
        entry: Option<ListEntry>,
        follow_up: Option<Target>,
    ) -> RemoteNext {
        match follow_up {
            Some(target) => self.check_target(state, entry, target),
            None => self.accept_entry(state, entry),
        }
    }

    /// With READ on a local link target, reads its bucket's encryption unless the run is
    /// protected or owns the target, then heads it. A target the creator may not read is left out.
    fn entry_access(
        &mut self,
        mut state: AuthDir,
        entry: Option<ListEntry>,
        target: Target,
        result: IoResult,
    ) -> RemoteNext {
        match bucket_answer(result) {
            Ok(_) if !self.run.protected && !target.owned => {
                let key = Key::from(target.bucket.as_bytes().to_vec());
                state.checking = Some(DirCheck {
                    entry,
                    follow_up: None,
                    phase: CheckPhase::LocalEncrypt(target),
                });
                self.step = RemoteStep::AuthList(Box::new(state));
                Ok(Next::Call(IoCall::Read(vec![(
                    BUCKET_ENCRYPTION_KEYSPACE,
                    key,
                )])))
            }
            Ok(_) => self.head_local(state, entry, target),
            Err(CatalogError::Forbidden) => self.next_dir_auth(state),
            Err(CatalogError::NotFound) => Self::failed(ContractError::NotFound {
                message: format!("{} does not exist", target.key),
            }),
            Err(error) => Err(error),
        }
    }

    fn accept_entry(&mut self, mut state: AuthDir, entry: Option<ListEntry>) -> RemoteNext {
        state.any_allowed = true;
        if state.stat {
            return Ok(Next::Done(HostRpcResult::StorageStat {
                entry: Some(super::data::folder_entry()),
            }));
        }
        if let Some(entry) = entry {
            state
                .allowed
                .entry(entry.name)
                .and_modify(|is_dir| *is_dir |= entry.directory)
                .or_insert(entry.directory);
        }
        self.next_dir_auth(state)
    }

    fn check_target(
        &mut self,
        mut state: AuthDir,
        entry: Option<ListEntry>,
        target: Target,
    ) -> RemoteNext {
        let holder = target.node.unwrap_or(state.holder);
        if holder == self.run.node_id {
            let access = ObjectAccessOperation::new(
                &creator_auth(&self.run),
                self.run.node_id,
                (&target.bucket, &target.key),
                Permission::READ,
            )
            .owned(target.owned);
            state.checking = Some(DirCheck {
                entry,
                follow_up: None,
                phase: CheckPhase::LocalAccess(target),
            });
            self.step = RemoteStep::AuthList(Box::new(state));
            return Ok(Next::Call(IoCall::child(access)));
        }
        let call = run_read(&self.run, holder, target, (true, None)).ok_or(IoError::Unfinished)?;
        state.checking = Some(DirCheck {
            entry,
            follow_up: None,
            phase: CheckPhase::Remote,
        });
        self.step = RemoteStep::AuthList(Box::new(state));
        Ok(Next::Call(call))
    }

    fn head_local(
        &mut self,
        mut state: AuthDir,
        entry: Option<ListEntry>,
        target: Target,
    ) -> RemoteNext {
        let head = HeadObjectOperation::new(HeadObjectInput {
            bucket: target.bucket,
            key: target.key,
            version_id: target.version,
        });
        state.checking = Some(DirCheck {
            entry,
            follow_up: None,
            phase: CheckPhase::LocalHead,
        });
        self.step = RemoteStep::AuthList(Box::new(state));
        Ok(Next::Call(IoCall::child(head)))
    }
}

#[derive(Debug, PartialEq)]
enum CheckPhase {
    LinkPin,
    Remote,
    LocalAccess(Target),
    LocalEncrypt(Target),
    LocalHead,
}

#[derive(Debug, PartialEq)]
struct DirCheck {
    entry: Option<ListEntry>,
    follow_up: Option<Target>,
    phase: CheckPhase,
}

#[derive(Debug, PartialEq)]
struct AuthDir {
    stat: bool,
    holder: NodeId,
    bucket: String,
    pending: VecDeque<(String, Ulid, Option<ListEntry>)>,
    checking: Option<DirCheck>,
    allowed: BTreeMap<String, bool>,
    any_allowed: bool,
}

#[derive(Debug, PartialEq)]
enum PinPhase {
    Remote,
    LocalAccess(Target),
    LocalEncrypt(Target),
    LocalHead,
}

#[derive(Debug, PartialEq)]
enum RemoteStep {
    PinCheck(PinPhase),
    Head,
    /// The storage rules of the file, before anything of it is told.
    Stated(u64, HashMap<String, Vec<u8>>),
    Read,
    Rules(ChunkStream),
    Collect,
    AuthList(Box<AuthDir>),
}

/// Where a named file lies.
#[derive(Debug, PartialEq)]
pub(super) enum PartAnswer {
    /// This node coordinates the name, or the bucket is not split.
    Here,
    /// The node that coordinates the name has no file of it.
    Missing,
    /// The exact version to read, with the node that coordinates its name.
    There(NodeId, Target),
    /// The exact version as a task input, admitted by the node that coordinates its name.
    Described(Box<CapturedInput>),
    /// The storage rules of the file keep it from this node.
    Ruled(CatalogError),
    Refused(ContractError),
}

/// Finds the node that coordinates a named file of a split bucket, and asks it as a person for the
/// current version of a name without one, once more after a refusal, as the file may move. As over
/// S3, a copy here gives an exact version, and the current one only while that node is silent.
#[derive(Debug, PartialEq)]
pub(super) struct FindPartOperation {
    auth: AuthContext,
    local: NodeId,
    target: Target,
    binding: Option<DistributionBinding>,
    group_id: GroupId,
    refused: bool,
    /// Ends with what the node tells about the exact version.
    describe: bool,
    /// A copy here does not stand in for a silent node, as it may lag behind.
    owner_only: bool,
    step: PartStep,
}

#[derive(Debug, PartialEq)]
enum PartStep {
    Bucket,
    Route,
    /// Whether the bytes of the exact version lie here too.
    Copy(NodeId, Ulid),
    Current(NodeId),
    /// The node is silent; whether this node keeps a complete copy of its part.
    Silent(ContractError),
    Described(NodeId, Ulid),
}

type PartNext = Result<Next<PartAnswer>, CatalogError>;

impl Operation for FindPartOperation {
    type Output = PartAnswer;
    type Error = CatalogError;

    fn first(&mut self) -> PartNext {
        let bucket = GetBucketOperation::new(self.target.bucket.clone());
        Ok(Next::Call(IoCall::child(bucket)))
    }

    fn next(&mut self, result: IoResult) -> PartNext {
        match std::mem::replace(&mut self.step, PartStep::Route) {
            PartStep::Bucket => {
                match result.child::<BucketInfo, GetBucketError>()? {
                    Ok(info) => (self.binding, self.group_id) = (info.distribution, info.group_id),
                    Err(GetBucketError::NotFound) => {}
                    Err(error) => return Err(CatalogError::Storage(error.to_string())),
                }
                self.find_node()
            }
            PartStep::Route => self.routed(result.child()?),
            PartStep::Copy(node, version) => {
                match result.child::<HeadObjectResult, HeadObjectError>()? {
                    Ok(head) if head.location.is_some() => Ok(Next::Done(PartAnswer::Here)),
                    _ => self.found(node, version),
                }
            }
            PartStep::Current(node) => self.answered(node, result.child()?),
            PartStep::Silent(error) => Ok(Next::Done(
                match result.child::<ReadRoute, GuardError>()? {
                    Ok(ReadRoute::Local { catching_up: false }) => PartAnswer::Here,
                    _ => PartAnswer::Refused(error),
                },
            )),
            PartStep::Described(node, version) => self.capture((node, version), result),
        }
    }
}

impl FindPartOperation {
    pub(super) fn new(auth: AuthContext, local: NodeId, target: Target) -> Self {
        Self {
            auth,
            local,
            target,
            binding: None,
            group_id: GroupId::nil(),
            refused: false,
            describe: false,
            owner_only: false,
            step: PartStep::Bucket,
        }
    }

    /// Takes the current version only from the node that coordinates the name.
    pub(super) fn owner_only(mut self) -> Self {
        self.owner_only = true;
        self
    }

    /// Asks the node for the exact version too, which checks the person's rights and account.
    pub(super) fn described(mut self) -> Self {
        self.describe = true;
        self
    }

    fn find_node(&self) -> PartNext {
        Ok(match &self.binding {
            Some(split) => Next::Call(IoCall::child(current_coordinator(split, &self.target.key))),
            None => Next::Done(PartAnswer::Here),
        })
    }

    fn routed(&mut self, route: Result<Option<(Ulid, NodeId)>, GuardError>) -> PartNext {
        let route = route.map_err(|error| CatalogError::Unavailable(error.to_string()))?;
        let Some((_, node)) = route else {
            return Ok(Next::Done(PartAnswer::Here));
        };
        self.target.node = Some(node);
        if let Some(version) = self.target.version {
            self.step = PartStep::Copy(node, version);
            let head = HeadObjectOperation::new(HeadObjectInput {
                bucket: self.target.bucket.clone(),
                key: self.target.key.clone(),
                version_id: Some(version),
            });
            return Ok(Next::Call(IoCall::child(head)));
        }
        self.step = PartStep::Current(node);
        let request = LocationSummaryRequest {
            realm_id: self.auth.realm_id,
            bucket: self.target.bucket.clone(),
            key: self.target.key.clone(),
            version_id: None,
            auth_context: self.auth.clone(),
        };
        let ask = RemoteLocationOperation::new(node, request);
        Ok(Next::Call(IoCall::child(ask)))
    }

    fn answered(
        &mut self,
        node: NodeId,
        answer: Result<LocationSummary, LocationSummaryError>,
    ) -> PartNext {
        let answer = match answer {
            Ok(summary) => match (summary.version_id, summary.group_id) {
                (Some(version), _) => return self.found(node, version),
                (None, Some(_)) => PartAnswer::Missing,
                // The node does not coordinate the name, or not any more.
                (None, None) if !self.refused => return self.ask_again(),
                (None, None) => {
                    let name = address_of(&self.target.bucket, &self.target.key, None);
                    PartAnswer::Refused(ContractError::internal(format!(
                        "{name} is moving to another node; try again later"
                    )))
                }
            },
            Err(LocationSummaryError::Denied) if !self.refused => return self.ask_again(),
            Err(LocationSummaryError::Denied) => {
                PartAnswer::Refused(refusal_error(BaoReadRefusal::ReadDenied))
            }
            Err(error) if self.owner_only => PartAnswer::Refused(no_answer(&error)),
            Err(error) => {
                let split = self.binding.as_ref().ok_or(IoError::Unfinished)?;
                self.step = PartStep::Silent(no_answer(&error));
                let kept = route_read(split, &self.target.key, false);
                return Ok(Next::Call(IoCall::child(kept)));
            }
        };
        Ok(Next::Done(answer))
    }

    fn ask_again(&mut self) -> PartNext {
        self.refused = true;
        self.find_node()
    }

    fn found(&mut self, node: NodeId, version: Ulid) -> PartNext {
        self.target.version = Some(version);
        let target = self.target.clone();
        if !self.describe {
            return Ok(Next::Done(PartAnswer::There(node, target)));
        }
        self.step = PartStep::Described(node, version);
        let read = exact_read((self.auth.clone(), true), node, target, (true, None));
        Ok(Next::Call(read.ok_or(IoError::Unfinished)?))
    }

    /// The version as an input without a grant, which only the node that told it may serve.
    fn capture(&self, (node, version): (NodeId, Ulid), result: IoResult) -> PartNext {
        let name = address_of(&self.target.bucket, &self.target.key, None);
        let answer = match ruled_answer(result.child()?, self.local, &name) {
            Ok(answer) => answer,
            Err(error) => return Ok(Next::Done(PartAnswer::Ruled(error))),
        };
        let (size, blake3, policies) = match answer {
            Ok(BaoReadOutput::Metadata {
                size,
                blake3,
                policies,
                ..
            }) => (size, blake3, policies),
            Ok(_) => return Err(IoError::Unfinished.into()),
            Err(error) => return Ok(Next::Done(PartAnswer::Refused(not_missing(error, &name)))),
        };
        let captured = CapturedInput {
            destination_key: String::new(),
            source_node_id: node,
            version_id: version,
            content: InputContent::Blake3(blake3),
            bytes: size,
            policies,
            source_group_id: self.group_id,
            public: false,
            link: None,
            source_pin: None,
            served_by: None,
            database: None,
            releases: Vec::new(),
            releases_complete: false,
            grant: None,
        };
        Ok(Next::Done(PartAnswer::Described(Box::new(captured))))
    }
}

/// How long one page of a listing may ask other nodes in the name of a person.
const LISTING_SECS: u64 = 60;

/// Lists one page of a folder: of a bucket on this node every name, of a split bucket over all its
/// nodes what the person may read. Such a page is refused when it may lack a file, also when a copy
/// listed a part, which may be behind. Only a complete copy here stands in for a silent node.
#[derive(Debug, PartialEq)]
pub(super) struct ListFolderOperation {
    auth: AuthContext,
    node: PageNode,
    info: BucketInfo,
    request: ListRequest,
    copied: bool,
    now_ms: u64,
}

impl Operation for ListFolderOperation {
    type Output = ObjectPage<RangeEntry>;
    type Error = CatalogError;

    fn stamp(&mut self, now_ms: u64) {
        self.now_ms = now_ms;
    }

    fn first(&mut self) -> Result<Next<Self::Output>, CatalogError> {
        let expiry = self.now_ms / 1000 + LISTING_SECS;
        let access = MemberAccess::Delegated(DelegatedCaller {
            user_id: self.auth.user_id,
            group_id: self.info.group_id,
            credential_id: session_credential(self.auth.session.as_ref()),
            restrictions: self.auth.path_restrictions.clone(),
            credential_expiry: expiry,
        });
        let split = self.info.distribution.is_some();
        let (caller, request) = (split.then_some((&self.auth, expiry)), self.request.clone());
        let list =
            ObjectPageOperation::<RangeEntry>::new(self.node, access, &self.info, caller, request);
        Ok(Next::Call(IoCall::child(
            list.hiding_unreadable(self.copied),
        )))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<Self::Output>, CatalogError> {
        let prefix = self.request.prefix.as_deref().unwrap_or_default();
        let folder = format!("{}/{prefix}", self.request.bucket);
        let reason = match result.child::<Self::Output, PageError>()? {
            Ok(page) if page.stale_ranges.is_empty() || self.copied => return Ok(Next::Done(page)),
            Err(error) if self.info.distribution.is_none() => {
                return Err(CatalogError::Storage(error.to_string()));
            }
            Err(PageError::Relay(refusal)) if refusal.status == 403 => {
                return Err(CatalogError::Refused(format!(
                    "Files of {folder} cannot be listed, since a node that keeps some of them \
                     refuses the run's creator ({}). Check the account and its rights.",
                    refusal.message
                )));
            }
            Ok(_) | Err(PageError::Unanswered { .. }) => "a node does not answer".to_owned(),
            Err(error) => error.to_string(),
        };
        Err(CatalogError::Unavailable(format!(
            "Files of {folder} cannot be listed completely, since {reason}. Try again later."
        )))
    }
}

impl ListFolderOperation {
    pub(super) fn new(
        auth: &AuthContext,
        (node_id, realm_id): (NodeId, RealmId),
        info: &BucketInfo,
        request: ListRequest,
    ) -> Self {
        let ids = Some((node_id, realm_id));
        Self {
            auth: auth.clone(),
            node: PageNode {
                realm_id,
                node_id,
                ids,
            },
            info: info.clone(),
            request,
            copied: false,
            now_ms: 0,
        }
    }

    /// Takes the answer of a copy too, as this node keeps a complete one of the folder.
    pub(super) fn with_copy(mut self, copied: bool) -> Self {
        self.copied = copied;
        self
    }
}

/// A refused read of a file that is there: one that its node no longer has may only be moving.
pub(super) fn not_missing(error: ContractError, address: &str) -> ContractError {
    match error {
        ContractError::NotFound { .. } => ContractError::internal(format!(
            "{address} is deleted, a link, or moving to another node; try again later"
        )),
        error => error,
    }
}

/// Whether a run reads files in the parts of other nodes. Such a node knows neither path
/// limits nor who is behind an applet or a firing, and a protected run may read encrypted files.
pub(super) fn reads_parts(run: &WorkflowRunRecord) -> bool {
    let limited = run.path_restrictions.is_some() || run.applet.is_some();
    !limited && run.automation.is_none() && !run.protected
}

/// Attaches the admitted version for an unversioned directory child while keeping the original
/// pin identity so child grant lookup still matches precaptured links.
pub fn pin_directory_child(run: &WorkflowRunRecord, mut target: Target, local: NodeId) -> Target {
    if target.version.is_none() {
        let holder = target.node.unwrap_or(local);
        if let Some(pin) = run.directory_pins.iter().find(|pin| {
            pin.source_node_id.unwrap_or(local) == holder
                && pin.bucket == target.bucket
                && pin.key == target.key
        }) {
            target.version = Some(pin.version_id);
        }
    }
    target
}

/// Resolves a precaptured link or directory child, returning `(admitted_pin, resolved_target)`.
/// `admitted_pin` keeps the original `(node, bucket, key)` with its admitted `pin_version_id`.
pub fn resolve_pin(run: &WorkflowRunRecord, target: Target, local: NodeId) -> (Target, Target) {
    let mut pin = pin_directory_child(run, target, local);
    let holder = pin.node.unwrap_or(local);
    if pin.version.is_none()
        && let Some(entry) = run.captured_remote.iter().find(|entry| {
            entry.pin_node_id == holder
                && entry.pin_bucket == pin.bucket
                && entry.pin_key == pin.key
        })
    {
        pin.version = Some(entry.pin_version_id);
    }
    let Some(version) = pin.version else {
        return (pin.clone(), pin);
    };
    let Some(entry) = run.captured_remote.iter().find(|entry| {
        entry.pin_node_id == holder
            && entry.pin_bucket == pin.bucket
            && entry.pin_key == pin.key
            && entry.pin_version_id == version
    }) else {
        return (pin.clone(), pin);
    };
    let mut resolved = pin.clone();
    if let InputSource::S3 {
        bucket,
        key,
        version_id,
    } = &entry.resolved.source
        && let Some(resolved_ver) = version_id
            .as_deref()
            .and_then(|v| Ulid::from_string(v).ok())
    {
        resolved.bucket = bucket.clone();
        resolved.key = key.clone();
        resolved.version = Some(resolved_ver);
        resolved.node = entry.resolved.source_node_id.or(Some(holder));
        resolved.owned = false;
    }
    (pin, resolved)
}

/// Rewrites a precaptured link or captured directory child to its resolved versioned object so
/// coordinator reads work both locally and after cross-node resume.
pub fn resolve_precaptured(run: &WorkflowRunRecord, target: Target, local: NodeId) -> Target {
    resolve_pin(run, target, local).1
}

/// Whether `resolved` points to a different `(holder, bucket, key, version)` than `pin`.
pub(super) fn is_link_alias(pin: &Target, resolved: &Target, local: NodeId) -> bool {
    let pin_node = pin.node.unwrap_or(local);
    let resolved_node = resolved.node.unwrap_or(local);
    resolved_node != pin_node
        || resolved.bucket != pin.bucket
        || resolved.key != pin.key
        || resolved.version != pin.version
}

/// Whether `(holder, bucket, key)` is an admitted directory or lies in one. A folder above an
/// admitted directory is read as it is, since only a part of it was captured.
pub(super) fn has_captured_dir(
    run: &WorkflowRunRecord,
    local: NodeId,
    holder: NodeId,
    bucket: &str,
    key: &str,
) -> bool {
    let prefix = match key.is_empty() || key.ends_with('/') {
        true => key.to_owned(),
        false => format!("{key}/"),
    };
    run.directory_roots.iter().any(|root| {
        root.source_node_id.unwrap_or(local) == holder
            && root.bucket == bucket
            && prefix.starts_with(&root.prefix)
    })
}

/// Captures `(object_key, immediate_entry)` pairs for per-entry READ authorization of local
/// captured listings, including nested empty directory roots.
pub(super) fn captured_pins(
    run: &WorkflowRunRecord,
    local: NodeId,
    holder: NodeId,
    bucket: &str,
    key: &str,
) -> Vec<(String, ListEntry)> {
    let prefix = match key.is_empty() || key.ends_with('/') {
        true => key.to_owned(),
        false => format!("{key}/"),
    };
    let mut out = Vec::new();
    for pin in &run.directory_pins {
        if pin.source_node_id.unwrap_or(local) != holder || pin.bucket != bucket {
            continue;
        }
        let Some(rest) = pin.key.strip_prefix(&prefix) else {
            continue;
        };
        if rest.is_empty() {
            continue;
        }
        let entry = match rest.split_once('/') {
            Some((dir, _)) if !dir.is_empty() => ListEntry {
                name: dir.to_owned(),
                directory: true,
            },
            None => ListEntry {
                name: rest.to_owned(),
                directory: false,
            },
            _ => continue,
        };
        out.push((pin.key.clone(), entry));
    }
    for root in &run.directory_roots {
        if root.source_node_id.unwrap_or(local) != holder || root.bucket != bucket {
            continue;
        }
        let Some(rest) = root.prefix.strip_prefix(&prefix) else {
            continue;
        };
        let rest = rest.trim_end_matches('/');
        if rest.is_empty() {
            continue;
        }
        let dir = rest.split('/').next().unwrap_or_default();
        if !dir.is_empty() {
            out.push((
                root.prefix.clone(),
                ListEntry {
                    name: dir.to_owned(),
                    directory: true,
                },
            ));
        }
    }
    out
}

/// Remote `(object_key, version_id, Option<ListEntry>)` entries that must pass live READ
/// authorization on `holder` before `RemoteReadOperation` exposes `List` or folder `Stat`.
fn remote_dir_checks(
    run: &WorkflowRunRecord,
    holder: NodeId,
    bucket: &str,
    key: &str,
) -> Vec<(String, Ulid, Option<ListEntry>)> {
    let prefix = match key.is_empty() || key.ends_with('/') {
        true => key.to_owned(),
        false => format!("{key}/"),
    };
    let mut out = Vec::new();
    for pin in &run.directory_pins {
        if pin.source_node_id != Some(holder) || pin.bucket != bucket {
            continue;
        }
        let Some(rest) = pin.key.strip_prefix(&prefix) else {
            continue;
        };
        if rest.is_empty() {
            continue;
        }
        let entry = match rest.split_once('/') {
            Some((dir, _)) if !dir.is_empty() => ListEntry {
                name: dir.to_owned(),
                directory: true,
            },
            None => ListEntry {
                name: rest.to_owned(),
                directory: false,
            },
            _ => continue,
        };
        out.push((pin.key.clone(), pin.version_id, Some(entry)));
    }
    for root in &run.directory_roots {
        if root.source_node_id != Some(holder) || root.bucket != bucket {
            continue;
        }
        let Some(version_id) = root.version_id else {
            continue;
        };
        if root.prefix == prefix {
            out.push((root.prefix.clone(), version_id, None));
            continue;
        }
        let Some(rest) = root.prefix.strip_prefix(&prefix) else {
            continue;
        };
        let rest = rest.trim_end_matches('/');
        if rest.is_empty() {
            continue;
        }
        let dir = rest.split('/').next().unwrap_or_default();
        if !dir.is_empty() {
            out.push((
                root.prefix.clone(),
                version_id,
                Some(ListEntry {
                    name: dir.to_owned(),
                    directory: true,
                }),
            ));
        }
    }
    out
}

/// Builds a holder read for the exact `(bucket, key, version)` without resolving precaptured links.
pub(super) fn exact_read(
    (auth, disallow_encrypted): (AuthContext, bool),
    holder: NodeId,
    target: Target,
    (metadata_only, range): (bool, Option<Range<u64>>),
) -> Option<IoCall> {
    let realm_id = auth.realm_id;
    let request = BaoReadRequest {
        auth_context: auth,
        realm_id,
        target: BaoReadTarget::ExactVersion(VersionedObjectArn {
            realm_id,
            node_id: holder,
            bucket: target.bucket,
            key: target.key,
            version: target.version?,
        }),
        expected_blake3: None,
        metadata_only,
        destination: None,
        known_refs: Vec::new(),
        range,
        disallow_encrypted,
    };
    Some(IoCall::child(ManagedReadOperation::new(holder, request)))
}

fn run_read(
    run: &WorkflowRunRecord,
    holder: NodeId,
    target: Target,
    part: (bool, Option<Range<u64>>),
) -> Option<IoCall> {
    exact_read((creator_auth(run), !run.protected), holder, target, part)
}

/// Checks READ on an exact link version at `holder` via `BaoReadTarget::LinkAccess`.
pub(super) fn link_check(run: &WorkflowRunRecord, holder: NodeId, pin: &Target) -> Option<IoCall> {
    let request = BaoReadRequest {
        auth_context: creator_auth(run),
        realm_id: run.realm_id,
        target: BaoReadTarget::LinkAccess(VersionedObjectArn {
            realm_id: run.realm_id,
            node_id: holder,
            bucket: pin.bucket.clone(),
            key: pin.key.clone(),
            version: pin.version?,
        }),
        expected_blake3: None,
        metadata_only: true,
        destination: None,
        known_refs: Vec::new(),
        range: None,
        disallow_encrypted: !run.protected,
    };
    Some(IoCall::child(ManagedReadOperation::new(holder, request)))
}

/// The read of an exact version `node` holds, as the run's creator; `None` without a version.
pub fn read_call(
    run: &WorkflowRunRecord,
    target: &Target,
    node: NodeId,
    (metadata_only, range): (bool, Option<Range<u64>>),
) -> Option<IoCall> {
    let target = resolve_precaptured(run, target.clone(), node);
    let holder = target.node.unwrap_or(node);
    run_read(run, holder, target, (metadata_only, range))
}

/// Maps a holder refusal onto the coordinator error class without hiding backend faults.
pub(super) fn refusal_error(refusal: BaoReadRefusal) -> ContractError {
    let message = format!("the holder refused the read: {refusal:?}");
    match refusal {
        BaoReadRefusal::ReadDenied => ContractError::Denied {
            message:
                "the node that keeps the file does not give it to this run: the run's creator \
                      may not read it, the account is switched off, the file is encrypted, or it \
                      is moving to another node"
                    .into(),
        },
        BaoReadRefusal::BucketLocked(_) => ContractError::Denied { message },
        BaoReadRefusal::NotFound => ContractError::NotFound { message },
        BaoReadRefusal::InvalidTarget => ContractError::Invalid { message },
        BaoReadRefusal::BackendFailure
        | BaoReadRefusal::HashMismatch
        | BaoReadRefusal::RealmPeerDenied
        | BaoReadRefusal::HeldBy { .. } => ContractError::Internal { message },
    }
}

/// The answer of a [`read_call`], or the refusal the coordinator reads.
pub fn read_answer(result: IoResult) -> Result<Result<BaoReadOutput, ContractError>, CatalogError> {
    Ok(read_outcome(result.child::<BaoReadOutput, BaoReadError>()?))
}

/// As [`read_answer`], and says which storage rule of the file keeps it from the run's node.
pub(super) fn file_answer(
    result: IoResult,
    node: NodeId,
    address: &str,
) -> Result<Result<BaoReadOutput, ContractError>, CatalogError> {
    let answer = ruled_answer(result.child()?, node, address);
    Ok(answer.unwrap_or_else(|error| Err(call_failure(error))))
}

/// The answer, or as an error which storage rule of the file keeps it from `node`.
fn ruled_answer(
    answer: Result<BaoReadOutput, BaoReadError>,
    node: NodeId,
    address: &str,
) -> Result<Result<BaoReadOutput, ContractError>, CatalogError> {
    let error = match answer {
        Err(BaoReadError::Gate(error)) => error,
        Err(BaoReadError::PolicyDenied { policy_ids }) => PolicyGateError::Denied { policy_ids },
        Err(BaoReadError::NoDestination | BaoReadError::GovernedUnavailable) => {
            PolicyGateError::NoSubject
        }
        answer => return Ok(read_outcome(answer)),
    };
    let name = format!("the file {address}");
    Err(refusal(node, |_| name.as_str(), error))
}

fn read_outcome(
    answer: Result<BaoReadOutput, BaoReadError>,
) -> Result<BaoReadOutput, ContractError> {
    answer.map_err(|error| match error {
        BaoReadError::Refused(refusal) => refusal_error(refusal),
        error => no_answer(&error),
    })
}

fn no_answer(error: &dyn std::fmt::Display) -> ContractError {
    let text = format!("the node that keeps the file does not answer, try again later: {error}");
    ContractError::internal(text)
}

#[cfg(test)]
#[path = "remote_tests.rs"]
mod tests;
