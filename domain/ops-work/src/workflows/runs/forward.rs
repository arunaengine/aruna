//! Sends a file of a run to the node that coordinates its name in a split bucket, as one signed
//! upload in the name of the run's creator, and reads back what arrived there.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::time::Duration;

use aruna_core::calls::{IoCall, IoError, IoResult, Next};
use aruna_core::id::NodeId;
use aruna_core::member_read::{MemberBody, MemberMethod};
use aruna_core::operation::Operation;
use aruna_core::stream::{BackendStream, StreamError};
use aruna_core::structs::checksum::HASH_SHA256;
use aruna_core::structs::execution::workflow_run::WorkflowRunRecord;
use aruna_core::structs::placement::policy::PlacementPolicyRef;
use aruna_core::structs::storage::distribution::delegation::{
    COPY_CONTEXT_HEADER, CopyContext, DelegationError,
};
use aruna_core::types::GroupId;
use aruna_ops_data::replication::bao_read::BaoReadOutput;
use aruna_ops_data::s3::object::member::read::{
    MemberCallOperation, MemberPayload, MemberRefusal, MemberRequest, MemberTarget,
};
use aruna_ops_data::s3::object::range_list::DelegatedCaller;
use aruna_workflow_contract::ContractError;
use bytes::Bytes;
use ulid::Ulid;

use super::creator_auth;
use super::data::{StoredFile, Target, address_of, run_origin};
use super::remote::{FindPartOperation, PartAnswer, exact_read, file_answer, not_missing};
use crate::workflows::CatalogError;

/// How long the node may take to accept an upload in the name of a person.
const UPLOAD_SECS: u64 = 60;
/// How long that node may take no byte and give no answer. Storing the end of a large file counts.
const SILENT_LIMIT: Duration = Duration::from_secs(10 * 60);
const EXISTS: u16 = 412;
const FORBIDDEN: u16 = 403;
const FAILED_THERE: u16 = 500;
/// The code of a node that got no further bytes of an upload for too long, sent with status 400.
const STALLED: &str = "RequestTimeout";

/// The bytes of a file with their number, when it is known before.
pub(super) type FileBody = (BackendStream<Result<Bytes, StreamError>>, Option<u64>);

/// Uploads one file to the node of its name. The file counts only once that node told the size and
/// checksums of exactly the version it stored. With `create_only` a file there stays and counts.
#[derive(Debug, PartialEq)]
pub(super) struct ForwardFileOperation {
    run: WorkflowRunRecord,
    group_id: GroupId,
    target: Target,
    there: MemberTarget,
    create_only: bool,
    policies: Vec<PlacementPolicyRef>,
    body: Option<FileBody>,
    now_ms: u64,
    step: ForwardStep,
}

#[derive(Debug, PartialEq)]
enum ForwardStep {
    Sent,
    /// Which version of the file lies there already.
    Existing,
    /// The node and version that are read back, and whether this upload made it.
    Arrived(NodeId, Ulid, bool),
}

type ForwardNext = Result<Next<Result<StoredFile, ContractError>>, CatalogError>;

impl Operation for ForwardFileOperation {
    type Output = Result<StoredFile, ContractError>;
    type Error = CatalogError;

    fn stamp(&mut self, now_ms: u64) {
        self.now_ms = now_ms;
    }

    fn first(&mut self) -> ForwardNext {
        let (stream, length) = self.body.take().ok_or(IoError::Unfinished)?;
        let context = CopyContext {
            policies: std::mem::take(&mut self.policies),
            origin: Some(run_origin(&self.run)),
            encrypted: self.run.protected,
        };
        let context = context.encode();
        let context = context.map_err(|error| CatalogError::Storage(error.to_string()))?;
        let mut headers = vec![(COPY_CONTEXT_HEADER.to_owned(), context)];
        headers.extend(length.map(|length| ("content-length".to_owned(), length.to_string())));
        if self.create_only {
            headers.push(("if-none-match".to_owned(), "*".to_owned()));
        }
        // Without a key of the person, that node judges the account; it learns the session here.
        let session = self.run.session.as_ref();
        let session = session.map(|session| format!(":{}:{}", session.kind, session.sid));
        let caller = DelegatedCaller {
            user_id: self.run.created_by,
            group_id: self.group_id,
            credential_id: session.unwrap_or_default(),
            restrictions: self.run.path_restrictions.clone(),
            credential_expiry: self.now_ms / 1000 + UPLOAD_SECS,
        };
        let request = MemberRequest {
            method: MemberMethod::Put,
            operation: "PutObject",
            bucket: self.target.bucket.clone(),
            key: self.target.key.clone(),
            query: None,
            headers,
            body: MemberPayload::Stream(stream, None),
        };
        let ids = Some((self.run.node_id, self.run.realm_id));
        let send = MemberCallOperation::write(ids, caller, self.there.clone(), request);
        Ok(Next::Call(IoCall::child(send.answer_within(SILENT_LIMIT))))
    }

    fn next(&mut self, result: IoResult) -> ForwardNext {
        let address = address_of(&self.target.bucket, &self.target.key, None);
        match std::mem::replace(&mut self.step, ForwardStep::Sent) {
            ForwardStep::Sent => match result.child::<MemberBody, MemberRefusal>()? {
                Ok(body) => match body.version() {
                    Some(version) => self.read_back(self.there.node_id, version, true),
                    None => Self::failed(ContractError::internal(format!(
                        "the node that keeps {address} did not name the version it stored"
                    ))),
                },
                Err(refusal) if self.create_only && refusal.status() == EXISTS => {
                    let (auth, local) = (creator_auth(&self.run), self.run.node_id);
                    let find = FindPartOperation::new(auth, local, self.target.clone());
                    self.step = ForwardStep::Existing;
                    Ok(Next::Call(IoCall::child(find)))
                }
                Err(refusal) => Self::failed(refused(refusal, &address)),
            },
            ForwardStep::Existing => match result.child::<PartAnswer, CatalogError>()?? {
                PartAnswer::There(node, target) => {
                    let version = target.version.ok_or(IoError::Unfinished)?;
                    self.read_back(node, version, false)
                }
                PartAnswer::Refused(error) => Self::failed(error),
                _ => Self::failed(ContractError::internal(format!(
                    "{address} was deleted or is moving to another node; try again later"
                ))),
            },
            ForwardStep::Arrived(node, version, made) => {
                match file_answer(result, self.run.node_id, &address)? {
                    Ok(BaoReadOutput::Metadata {
                        size,
                        blake3,
                        hashes,
                        ..
                    }) => Ok(Next::Done(Ok(StoredFile {
                        node,
                        version,
                        size,
                        sha256: hashes.get(HASH_SHA256).map(hex::encode),
                        blake3: Some(hex::encode(blake3)),
                        made,
                    }))),
                    Ok(_) => Err(IoError::Unfinished.into()),
                    Err(error) => Self::failed(not_missing(error, &address)),
                }
            }
        }
    }
}

impl ForwardFileOperation {
    pub(super) fn new(
        run: &WorkflowRunRecord,
        (group_id, target): (GroupId, &Target),
        there: MemberTarget,
        policies: Vec<PlacementPolicyRef>,
        body: FileBody,
    ) -> Self {
        Self {
            run: run.clone(),
            group_id,
            target: target.clone(),
            there,
            create_only: false,
            policies,
            body: Some(body),
            now_ms: 0,
            step: ForwardStep::Sent,
        }
    }

    pub(super) fn create_only(mut self, create_only: bool) -> Self {
        self.create_only = create_only;
        self
    }

    fn failed(error: ContractError) -> ForwardNext {
        Ok(Next::Done(Err(error)))
    }

    fn read_back(&mut self, node: NodeId, version: Ulid, made: bool) -> ForwardNext {
        let target = Target {
            version: Some(version),
            ..self.target.clone()
        };
        self.step = ForwardStep::Arrived(node, version, made);
        let read = exact_read((creator_auth(&self.run), false), node, target, (true, None));
        Ok(Next::Call(read.ok_or(IoError::Unfinished)?))
    }
}

/// Why a file was not taken by its node. Only what waiting may change is a fault of the host.
pub(super) fn refused(refusal: MemberRefusal, address: &str) -> ContractError {
    let status = refusal.status();
    let stalled =
        matches!(&refusal, MemberRefusal::Refused { code: Some(code), .. } if code == STALLED);
    let reason = match refusal {
        MemberRefusal::Refused { message, code, .. } => match message.is_empty() {
            true => code.unwrap_or_else(|| format!("status {status}")),
            false => message,
        },
        MemberRefusal::Route(error) => error.to_string(),
        MemberRefusal::Broken(reason) | MemberRefusal::Failed(reason) => reason,
        MemberRefusal::Unreachable { .. } | MemberRefusal::NoHolder { .. } => {
            "it does not answer".to_owned()
        }
    };
    // A node that hung or whose clock is off finds the request too old; a new one may pass.
    let too_old = reason.contains(&DelegationError::Expired.to_string());
    let message = format!("the node that keeps {address} did not take the file: {reason}");
    match status {
        _ if too_old || stalled => ContractError::internal(message),
        FAILED_THERE.. => ContractError::internal(message),
        FORBIDDEN => ContractError::Denied { message },
        _ => ContractError::unsupported(message),
    }
}

#[cfg(test)]
#[path = "forward_tests.rs"]
mod tests;
