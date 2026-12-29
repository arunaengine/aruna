//! Database release membership: tagged release crate versions, the rows that find them, and
//! the check which exact versions a release pins, decided with the caller's own access.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use aruna_core::calls::{IoCall, IoError, IoResult, Next};
use aruna_core::errors::ConversionError;
use aruna_core::id::NodeId;
use aruna_core::keyspaces::{
    BUCKET_RELEASE_KEYSPACE, DISTRIBUTION_FENCE_KEYSPACE, DISTRIBUTION_KEYSPACE,
};
use aruna_core::operation::Operation;
use aruna_core::structs::identity::auth::{AuthContext, Permission};
use aruna_core::structs::identity::identifier::{Identifier, IdentifierTarget};
use aruna_core::structs::identity::realm::RealmId;
use aruna_core::structs::storage::blob::BucketInfo;
use aruna_core::structs::storage::bucket_metadata::{
    RELEASE_TAG, ReleasePointer, ReleaseRef, release_prefix,
};
use aruna_core::structs::storage::distribution::KeyRange;
use aruna_core::structs::storage::distribution::fence::LocalFence;
use aruna_core::structs::storage::distribution::snapshot::DistributionView;
use aruna_core::structs::storage::global_id::GlobalId;
use aruna_core::structs::storage::origin::OriginVersion;
use aruna_core::structs::storage::release::{
    CrateBytes, CrateRead, CrateReadError, HolderAnswer, HolderAsk, ValidRelease,
};
use aruna_core::structs::storage::release::{MembershipQuery, ReleaseMembers};
use aruna_core::structs::storage::replication::{ARUNA_DATA_PREFIX, VersionedObjectArn};
use aruna_core::types::Key;
use serde_json::Value;
use thiserror::Error;
use ulid::Ulid;

use self::holder::{AskHolderError, AskHolderOperation, ReadCrateOperation};
use aruna_ops_identity::auth::request_authorization::BucketAccess;

pub mod access;
pub mod holder;
pub mod publish;
pub mod view;

/// Rows read per storage page while looking for a bucket's releases.
const ROW_PAGE: usize = 256;

#[derive(Debug, Error, PartialEq)]
pub enum ReleaseError {
    #[error("release state unavailable: {0}")]
    Unavailable(String),
}

/// Storage failures and unexpected answers leave the release state unknown.
impl From<IoError> for ReleaseError {
    fn from(error: IoError) -> Self {
        Self::Unavailable(error.to_string())
    }
}

type Step = Result<Next<MembersOutput>, ReleaseError>;

impl From<ConversionError> for ReleaseError {
    fn from(error: ConversionError) -> Self {
        Self::Unavailable(error.to_string())
    }
}

/// Where the bucket lives, for the exact ids its versions are named by.
#[derive(Clone, Copy, Debug)]
pub struct BucketScope<'a> {
    pub realm_id: RealmId,
    pub node_id: NodeId,
    pub bucket: &'a str,
    pub info: &'a BucketInfo,
}

impl BucketScope<'_> {
    /// The exact id of a version of this bucket: its global id in a distributed bucket, else
    /// the versioned node ARN.
    pub fn exact(&self, key: &str, version_id: Ulid) -> Option<OriginVersion> {
        exact_id(
            self.realm_id,
            self.node_id,
            (self.bucket, self.info),
            key,
            version_id,
        )
    }
}

/// A bucket's identity, kept by the operations that run after their caller's borrow ended.
#[derive(Clone, Debug, PartialEq)]
pub struct OwnedScope {
    pub realm_id: RealmId,
    pub node_id: NodeId,
    pub bucket: String,
    pub info: BucketInfo,
}

impl OwnedScope {
    pub fn of(scope: BucketScope<'_>) -> Self {
        Self {
            realm_id: scope.realm_id,
            node_id: scope.node_id,
            bucket: scope.bucket.to_string(),
            info: scope.info.clone(),
        }
    }

    pub fn scope(&self) -> BucketScope<'_> {
        BucketScope {
            realm_id: self.realm_id,
            node_id: self.node_id,
            bucket: &self.bucket,
            info: &self.info,
        }
    }
}

/// The caller's loaded rules and policies; compared by identity, since they are read once.
#[derive(Clone)]
pub struct Access(pub Arc<BucketAccess>);

impl std::fmt::Debug for Access {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("Access")
    }
}

impl PartialEq for Access {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.0, &other.0)
    }
}

/// What one membership check covers.
#[derive(Debug, PartialEq)]
pub struct MembersConfig {
    pub realm_id: RealmId,
    pub node_id: NodeId,
    pub bucket: String,
    pub info: BucketInfo,
    pub auth: AuthContext,
    pub access: Access,
    /// Asks other members of a distributed bucket; `None` answers only what is local.
    pub bearer: Option<String>,
    /// Empty lists every valid release.
    pub queries: Vec<MembershipQuery>,
    /// A holder answers for exactly these ranges and asks nobody else.
    pub ranges: Option<Vec<Ulid>>,
    /// Counts every release, whatever the caller may read, for a check that keeps pinned
    /// versions; its answers must never be shown to the caller.
    pub retention: bool,
}

#[derive(Debug, PartialEq)]
pub struct MembersOutput {
    pub answers: Vec<ReleaseMembers>,
    pub releases: Vec<ValidRelease>,
    /// `false` when some release could not be checked, so one may be missing.
    pub complete: bool,
    /// Ranges a holder was asked for but does not coordinate.
    pub refused: Vec<Ulid>,
}

/// Decides which releases pin the queried versions. Only a range's coordinator answers, since a
/// copy may lack a release: this node for its ranges, others asked with the caller's bearer. A
/// crate counts only when the caller may read it and its exact version carries the release tag.
#[derive(Debug, PartialEq)]
pub struct ReleaseMembersOperation {
    config: MembersConfig,
    state: MembersState,
    /// The ranges this node answers for; `None` answers for the whole bucket.
    local: Option<Vec<KeyRange>>,
    /// Ranges asked of their coordinator, with the node to ask.
    remote: Vec<(Ulid, NodeId)>,
    refused: Vec<Ulid>,
    candidates: Vec<(Ulid, ReleasePointer)>,
    asked: Vec<(NodeId, Vec<Ulid>)>,
    output: MembersOutput,
}

#[derive(Debug, PartialEq)]
enum MembersState {
    ReadSet,
    Rows,
    Crate,
    Holder,
}

impl Operation for ReleaseMembersOperation {
    type Output = MembersOutput;
    type Error = ReleaseError;

    fn first(&mut self) -> Step {
        let Some(binding) = &self.config.info.distribution else {
            // An ordinary bucket has no ranges a holder could answer for.
            if let Some(ids) = self.config.ranges.clone() {
                self.refused = ids;
                return Ok(self.finish());
            }
            return Ok(self.read_rows(None));
        };
        self.state = MembersState::ReadSet;
        Ok(Next::Call(IoCall::Read(vec![
            (
                DISTRIBUTION_KEYSPACE,
                binding.set_id.to_bytes().to_vec().into(),
            ),
            (
                DISTRIBUTION_FENCE_KEYSPACE,
                LocalFence::key(binding.set_id).into(),
            ),
        ])))
    }

    fn next(&mut self, result: IoResult) -> Step {
        match self.state {
            MembersState::ReadSet => self.on_set(result.values()?),
            MembersState::Rows => {
                let (values, next) = result.page()?;
                self.on_rows(values, next)
            }
            MembersState::Crate => {
                let read = result.child::<(CrateBytes, u64), CrateReadError>()?;
                self.on_crate(read.map(|(found, _)| found))
            }
            MembersState::Holder => {
                let answer = result.child::<HolderAnswer, AskHolderError>()?;
                Ok(self.on_holder(answer))
            }
        }
    }
}

impl ReleaseMembersOperation {
    pub fn new(config: MembersConfig) -> Self {
        let answers = vec![ReleaseMembers::complete(); config.queries.len()];
        Self {
            config,
            state: MembersState::ReadSet,
            local: None,
            remote: Vec::new(),
            refused: Vec::new(),
            candidates: Vec::new(),
            asked: Vec::new(),
            output: MembersOutput {
                answers,
                releases: Vec::new(),
                complete: true,
                refused: Vec::new(),
            },
        }
    }

    fn incomplete(&mut self) {
        self.output.complete = false;
        self.output
            .answers
            .iter_mut()
            .for_each(|answer| answer.complete = false);
    }

    fn read_rows(&mut self, after: Option<Key>) -> Next<MembersOutput> {
        self.state = MembersState::Rows;
        Next::Call(IoCall::Page {
            space: BUCKET_RELEASE_KEYSPACE,
            prefix: release_prefix(&self.config.bucket).into(),
            after,
            limit: ROW_PAGE,
        })
    }

    /// Splits the set's ranges into the ones this node coordinates and the ones asked of their
    /// coordinator; a holder refuses what it does not coordinate.
    fn plan(&mut self, view: &DistributionView, fence: &LocalFence) -> Next<MembersOutput> {
        let Some(member_id) =
            (self.config.info.distribution.as_ref()).map(|binding| binding.member_id)
        else {
            return self.read_rows(None);
        };
        let snapshot = view.snapshot();
        let mut local = Vec::new();
        for range in &snapshot.config.ranges {
            let asked =
                (self.config.ranges.as_ref()).is_none_or(|ids| ids.contains(&range.range_id));
            if !asked {
                continue;
            }
            if snapshot.lists_locally(member_id, range, fence) {
                local.push(range.clone());
                continue;
            }
            let coordinator = snapshot.list_holder(range).map(|member| member.node_id);
            match (&self.config.ranges, coordinator) {
                (Some(_), _) => self.refused.push(range.range_id),
                (None, Some(node)) if node != self.config.node_id => {
                    self.remote.push((range.range_id, node))
                }
                (None, _) => self.incomplete(),
            }
        }
        // A range that was split is none of the set's any more.
        let known = |id: &Ulid| {
            snapshot
                .config
                .ranges
                .iter()
                .any(|range| range.range_id == *id)
        };
        let asked = self.config.ranges.iter().flatten();
        self.refused.extend(asked.filter(|id| !known(id)));
        self.local = Some(local);
        self.read_rows(None)
    }

    fn on_set(&mut self, values: Vec<Option<aruna_core::types::Value>>) -> Step {
        let mut values = values.into_iter();
        let (Some(Some(set)), fence) = (values.next(), values.next().flatten()) else {
            self.incomplete();
            return Ok(self.finish());
        };
        let view = DistributionView::from_bytes(set.as_ref())?;
        let fence = LocalFence::decode(fence.as_deref())?;
        Ok(self.plan(&view, &fence))
    }

    fn on_rows(&mut self, values: Vec<(Key, aruna_core::types::Value)>, next: Option<Key>) -> Step {
        let prefix_len = release_prefix(&self.config.bucket).len();
        for (key, value) in values {
            let Some(id) = key
                .get(prefix_len..)
                .and_then(|id| <[u8; 16]>::try_from(id).ok())
            else {
                continue;
            };
            let pointer = ReleasePointer::from_bytes(value.as_ref())?;
            let held = (self.local.as_ref())
                .is_none_or(|ranges| ranges.iter().any(|range| range.contains(&pointer.key)));
            let wanted = self.config.queries.is_empty()
                || (self.config.queries.iter()).any(|query| {
                    query.key.starts_with(&pointer.prefix) && query.key != pointer.key
                });
            // A crate the caller may not read is never opened, so nothing of it shows.
            let readable = self.config.retention
                || (self.config.access.0).allows(Some(&pointer.key), &Permission::READ);
            if held && wanted && readable {
                self.candidates.push((Ulid::from_bytes(id), pointer));
            }
        }
        Ok(match next {
            Some(next) => self.read_rows(Some(next)),
            None => self.next_crate(),
        })
    }

    fn next_crate(&mut self) -> Next<MembersOutput> {
        let Some((version_id, pointer)) = self.candidates.last() else {
            return self.next_holder();
        };
        self.state = MembersState::Crate;
        let mut auth = self.config.auth.clone();
        if self.config.retention {
            auth.path_restrictions = None;
        }
        let read = CrateRead {
            bucket: self.config.bucket.clone(),
            key: pointer.key.clone(),
            version_id: *version_id,
            group_id: self.config.info.group_id,
            auth,
            realm_id: self.config.realm_id,
            node_id: self.config.node_id,
        };
        Next::Call(IoCall::child(ReadCrateOperation::new(read)))
    }

    fn on_crate(&mut self, read: Result<CrateBytes, CrateReadError>) -> Step {
        let Some((version_id, pointer)) = self.candidates.pop() else {
            return Err(ReleaseError::Unavailable("no crate was asked for".into()));
        };
        Ok(self.crate_read(version_id, pointer, read))
    }

    fn crate_read(
        &mut self,
        version_id: Ulid,
        pointer: ReleasePointer,
        read: Result<CrateBytes, CrateReadError>,
    ) -> Next<MembersOutput> {
        let crate_json = match read {
            // A purged version, or one of an earlier bucket of the name, is no release.
            Err(CrateReadError::Missing) => return self.next_crate(),
            Err(CrateReadError::Failed(_)) => {
                self.mark_asked(&pointer);
                return self.next_crate();
            }
            Ok(read) if read.metadata.get(RELEASE_TAG) != Some(&pointer.label) => {
                return self.next_crate();
            }
            Ok(read) => match serde_json::from_slice::<Value>(&read.bytes) {
                Ok(crate_json) => crate_json,
                Err(_) => {
                    self.mark_asked(&pointer);
                    return self.next_crate();
                }
            },
        };
        let config = &self.config;
        let scope = (config.bucket.as_str(), &config.info);
        let Some(crate_version) = exact_id(
            config.realm_id,
            config.node_id,
            scope,
            &pointer.key,
            version_id,
        ) else {
            return self.next_crate();
        };
        let release = ReleaseRef {
            crate_version,
            label: pointer.label.clone(),
            upstream: upstream_of(&crate_json),
        };
        let files = || graph(&crate_json).filter(|entity| entity["@type"] == "File");
        let ids: BTreeSet<&str> = files()
            .filter_map(|entity| entity["@id"].as_str())
            .collect();
        // The ids are of another kind when the bucket joined or left a distributed bucket since.
        let pinned: BTreeSet<(Option<String>, Ulid)> = files().filter_map(view::pin_of).collect();
        for (index, query) in config.queries.iter().enumerate() {
            let (key, version) = (&query.key, query.version_id);
            let id = exact_id(config.realm_id, config.node_id, scope, key, version);
            let member = key.starts_with(&pointer.prefix)
                && (id.is_some_and(|id| ids.contains(id.to_id().as_str()))
                    || pinned.contains(&(Some(key.clone()), version))
                    || pinned.contains(&(None, version)));
            if member {
                self.output.answers[index].releases.push(release.clone());
            }
        }
        self.output.releases.push(ValidRelease {
            release,
            key: pointer.key,
            version_id,
            prefix: pointer.prefix,
        });
        self.next_crate()
    }

    /// A crate that could not be read leaves the answers it may hold incomplete.
    fn mark_asked(&mut self, pointer: &ReleasePointer) {
        self.output.complete = false;
        for (index, query) in self.config.queries.iter().enumerate() {
            if query.key.starts_with(&pointer.prefix) {
                self.output.answers[index].complete = false;
            }
        }
    }

    fn next_holder(&mut self) -> Next<MembersOutput> {
        if self.remote.is_empty() {
            return self.finish();
        }
        let Some(bearer) = self.config.bearer.clone() else {
            // Without a bearer no other node is asked, so their ranges stay unchecked.
            self.remote.clear();
            self.incomplete();
            return self.finish();
        };
        let mut groups: BTreeMap<NodeId, Vec<Ulid>> = BTreeMap::new();
        for (range_id, node) in std::mem::take(&mut self.remote) {
            groups.entry(node).or_default().push(range_id);
        }
        self.asked = groups.into_iter().collect();
        self.ask_holder(bearer)
    }

    fn ask_holder(&mut self, bearer: String) -> Next<MembersOutput> {
        let Some((node_id, range_ids)) = self.asked.last().cloned() else {
            return self.finish();
        };
        self.state = MembersState::Holder;
        let ask = HolderAsk::Members {
            range_ids,
            queries: self.config.queries.clone(),
        };
        let holder = AskHolderOperation::new(node_id, &bearer, &self.config.bucket, ask)
            .infrastructure_only(self.config.realm_id);
        Next::Call(IoCall::child(holder))
    }

    fn on_holder(&mut self, answer: Result<HolderAnswer, AskHolderError>) -> Next<MembersOutput> {
        self.asked.pop();
        match answer {
            Ok(HolderAnswer::Members(members))
                if members.answers.len() == self.output.answers.len()
                    && members.refused.is_empty() =>
            {
                for (answer, more) in self.output.answers.iter_mut().zip(members.answers) {
                    answer.merge(more);
                }
                for release in members.releases {
                    if !self.output.releases.contains(&release) {
                        self.output.releases.push(release);
                    }
                }
                self.output.complete &= members.complete;
            }
            // The coordinator did not answer for all its ranges, so they stay unchecked.
            _ => self.incomplete(),
        }
        match self.config.bearer.clone() {
            Some(bearer) => self.ask_holder(bearer),
            None => self.finish(),
        }
    }

    fn finish(&mut self) -> Next<MembersOutput> {
        self.output.refused = std::mem::take(&mut self.refused);
        let complete = MembersOutput {
            answers: Vec::new(),
            releases: Vec::new(),
            complete: true,
            refused: Vec::new(),
        };
        Next::Done(std::mem::replace(&mut self.output, complete))
    }
}

/// Who asks: the context this node validated, and the bearer it was validated from.
#[derive(Clone, Copy, Debug)]
pub struct MembershipCaller<'a> {
    pub auth: &'a AuthContext,
    pub bearer: Option<&'a str>,
}

fn graph(crate_json: &Value) -> impl Iterator<Item = &Value> {
    crate_json["@graph"].as_array().into_iter().flatten()
}

/// The exact version the release crate pins for `key`, `None` when it pins none of it. A crate
/// without a graph, or a member whose id is no Aruna object version, is malformed.
pub fn pinned_version(
    crate_json: &Value,
    key: &str,
) -> Result<Option<VersionedObjectArn>, ConversionError> {
    let malformed = |reason: &str| ConversionError::FromStrError(reason.to_string());
    let graph = crate_json["@graph"].as_array();
    let graph = graph.ok_or_else(|| malformed("the release crate has no graph"))?;
    let Some(member) = graph.iter().find(|entity| entity["name"] == key) else {
        return Ok(None);
    };
    let id = member["@id"]
        .as_str()
        .ok_or_else(|| malformed("a member has no id"))?;
    let arn = id.strip_prefix(ARUNA_DATA_PREFIX);
    let arn = arn.ok_or_else(|| malformed("a member is no Aruna object"))?;
    Ok(Some(VersionedObjectArn::parse(arn)?))
}

/// The upstream identifiers the release crate's root names.
pub fn upstream_of(crate_json: &Value) -> Vec<Identifier> {
    let entities: BTreeMap<&str, &Value> = graph(crate_json)
        .filter_map(|entity| Some((entity["@id"].as_str()?, entity)))
        .collect();
    let Some(root) = entities.get("./") else {
        return Vec::new();
    };
    let ids = root["identifier"].as_array().into_iter().flatten();
    ids.filter_map(|reference| entities.get(reference["@id"].as_str()?))
        .filter_map(|entity| {
            Some(Identifier {
                name: entity["name"].as_str()?.to_string(),
                value: entity["value"].as_str()?.to_string(),
                url: entity["url"].as_str().unwrap_or_default().to_string(),
                target: IdentifierTarget::Key,
            })
        })
        .collect()
}

fn exact_id(
    realm_id: RealmId,
    node_id: NodeId,
    (bucket, info): (&str, &BucketInfo),
    key: &str,
    version_id: Ulid,
) -> Option<OriginVersion> {
    match info.distribution {
        Some(_) => Some(OriginVersion::Global(GlobalId::Version {
            realm_id,
            version_id,
        })),
        None => VersionedObjectArn::new(realm_id, node_id, bucket, key, version_id)
            .ok()
            .map(OriginVersion::Node),
    }
}

#[cfg(test)]
mod tests;
