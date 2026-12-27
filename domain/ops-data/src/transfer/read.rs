//! Reads objects through the GetObject operation: routed to the realm's holders, by token, by
//! key or as object info.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::{HashMap, VecDeque};
use std::time::SystemTime;
use ulid::Ulid;

use aruna_core::calls::{IoCall, IoError, IoResult, Next};
use aruna_core::compute::SharedSecret;
use aruna_core::effects::{BlobEffect, Effect, NetEffect};
use aruna_core::errors::{BlobError, ConversionError};
use aruna_core::events::{BlobEvent, Event, NetEvent};
use aruna_core::id::NodeId;
use aruna_core::keyspaces::{ABE_GRANT_KEYSPACE, OBJECT_METADATA_KEYSPACE};
use aruna_core::operation::Operation;
use aruna_core::rows::read_row;
use aruna_core::stream::{BackendStream, StreamError};
use aruna_core::structs::execution::job::input::RoCrateLimits;
use aruna_core::structs::identity::auth::{AuthContext, PathRestriction};
use aruna_core::structs::identity::realm::RealmId;
use aruna_core::structs::placement::policy::PlacementPolicyRef;
use aruna_core::structs::storage::abe::{AbeEffect, AbeError, EnvelopeArchive, ObjectEnvelope};
use aruna_core::structs::storage::abe_access::{KeyGrant, MAX_REQUESTS};
use aruna_core::structs::storage::blob::ArchiveKey;
use aruna_core::structs::storage::distribution::on_use::kept_copy;
use aruna_core::structs::storage::encryption::{BucketKeyError, ReadLease, TokenCredential};
use aruna_core::structs::storage::multipart::{
    MultipartChecksumType, MultipartObjectKey, MultipartObjectSummary,
};
use aruna_core::types::{Key, Value};
use aruna_core::user::id::UserId;
use bytes::Bytes;
use tracing::warn;

use crate::blob::holders::{GetHoldersError, GetHoldersOperation};
use crate::blob::promote::{PromoteError, PromotePendingOperation, Promotion};
use crate::blob::unlocked::DropReceivedOperation;
use crate::distribution::held::{HeldElsewhere, PullRequest};
use crate::distribution::source_plan::SourceKeep;
use crate::replication::bao_read::{BaoReadError, BaoReadOutput};
use crate::replication::managed_read::{LocalUserOperation, ManagedReadOperation};
use crate::s3::object::get::{
    GetObjectError, GetObjectInput, GetObjectOperation, GetObjectResult, locked,
};
use crate::s3::object::head::{
    HeadObjectError, HeadObjectInput, HeadObjectOperation, HeadObjectResult,
};
use crate::s3::object::lookup::{LookupError, summary_from_value};
use crate::transfer::copy::CopySourceConditions;
use crate::transfer::pull::{PullThroughOperation, Pulled, pin_call, pinned};
use crate::transfer::source_keep::{KeepFirstOperation, KeepStart};
use aruna_core::replication_protocol::{BaoReadRefusal, BaoReadRequest, BaoReadTarget};
use aruna_core::structs::storage::object_read::{
    ObjectInfo, ObjectRangeRequest, ResolvedObjectRange,
};
use aruna_ops_identity::abe::envelope::EnvelopeOperation;

type Turn<T> = Result<Next<T>, GetObjectError>;
type Read = Result<GetObjectResult, GetObjectError>;

/// The token credential of one S3 request and the limits of a promotion it starts.
#[derive(Clone, Debug, PartialEq)]
pub struct TokenRead {
    pub credential: TokenCredential,
    pub limits: RoCrateLimits,
}

/// One holder-backed read: the local version facts plus the caller's scoped
/// credential, so the routed result is never less constrained than the record.
#[derive(Debug, PartialEq)]
pub(super) struct RoutedRead {
    pub(super) user_id: UserId,
    pub(super) realm_id: RealmId,
    pub(super) blake3: [u8; 32],
    pub(super) version_id: Option<Ulid>,
    pub(super) metadata: HashMap<String, String>,
    pub(super) version_created_at: Option<SystemTime>,
    pub(super) source_policies: Vec<PlacementPolicyRef>,
    pub(super) restrictions: Option<Vec<PathRestriction>>,
}

/// How the consulted holders failed, folded so the final answer keeps the most
/// informative cause. A read where no holder served is absence only when every
/// holder confirmed absence.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct HolderFailures {
    /// Whether at least one holder answered at all, so zero holders stay
    /// distinguishable from every holder confirming absence.
    pub(super) contacted: bool,
    governed: bool,
    denied: bool,
    integrity: bool,
    unavailable: bool,
    pub(super) metadata_only: bool,
    /// A holder refused because its copy's bucket is locked there.
    locked: Option<Ulid>,
}

impl HolderFailures {
    pub(super) fn record(&mut self, error: BaoReadError) {
        self.contacted = true;
        match error {
            BaoReadError::Refused(BaoReadRefusal::NotFound) => {}
            BaoReadError::Refused(BaoReadRefusal::ReadDenied) => self.denied = true,
            BaoReadError::Refused(BaoReadRefusal::HashMismatch) => self.integrity = true,
            BaoReadError::Refused(BaoReadRefusal::BucketLocked(bucket_id)) => {
                self.locked = Some(bucket_id);
            }
            // A member keeping only the record proves no absence: the bytes are elsewhere.
            BaoReadError::Refused(
                BaoReadRefusal::BackendFailure
                | BaoReadRefusal::RealmPeerDenied
                | BaoReadRefusal::InvalidTarget
                | BaoReadRefusal::HeldBy { .. },
            ) => self.unavailable = true,
            BaoReadError::GovernedUnavailable
            | BaoReadError::PolicyRequired { .. }
            | BaoReadError::PolicyDenied { .. }
            | BaoReadError::Gate(_)
            | BaoReadError::NoDestination => self.governed = true,
            BaoReadError::Blob(_)
            | BaoReadError::Conversion(_)
            | BaoReadError::Unexpected { .. }
            | BaoReadError::NotFinished
            | BaoReadError::Io(_)
            | BaoReadError::ManagedCopy(_) => self.unavailable = true,
        }
    }

    pub fn into_error(self) -> GetObjectError {
        if let Some(bucket_id) = self.locked {
            return locked(BucketKeyError::Locked(bucket_id));
        }
        if self.governed {
            GetObjectError::GovernedUnavailable
        } else if self.integrity {
            GetObjectError::HolderIntegrityFailure
        } else if self.denied {
            GetObjectError::HolderAccessDenied
        } else if self.unavailable || self.metadata_only || !self.contacted {
            GetObjectError::HoldersUnavailable
        } else {
            GetObjectError::NoSuchKey
        }
    }

    pub fn consider(
        &mut self,
        result: Result<BaoReadOutput, BaoReadError>,
    ) -> Option<BaoReadOutput> {
        match result {
            Ok(output @ BaoReadOutput::Stream { .. }) => Some(output),
            Ok(BaoReadOutput::Metadata { .. } | BaoReadOutput::Authorized) => {
                self.contacted = true;
                self.metadata_only = true;
                None
            }
            Err(error) => {
                self.record(error);
                None
            }
        }
    }
}

/// Reads an object, continuing at the realm's holders when a User node has the record but not
/// the bytes; a routed range asks the holder for that range only. A token admits a read of a
/// locked bucket key, and a pending version is promoted first.
#[derive(Debug, PartialEq)]
pub struct GetRoutedOperation {
    input: GetObjectInput,
    restrictions: Option<Vec<PathRestriction>>,
    token: Option<TokenRead>,
    /// The first read, while a member keeps the reference it names.
    held: Option<Read>,
    step: RoutedStep,
}

#[derive(Debug, PartialEq)]
enum RoutedStep {
    Local,
    Keep,
    Again,
    Pull,
    User(Box<RoutedRead>),
    Holders,
    /// The read of a kept copy, whose stream the blob backend holds while it is read.
    Pin(Box<GetObjectResult>),
}

impl Operation for GetRoutedOperation {
    type Output = GetObjectResult;
    type Error = GetObjectError;

    fn first(&mut self) -> Turn<GetObjectResult> {
        Ok(Next::Call(self.read_local()))
    }

    fn next(&mut self, result: IoResult) -> Turn<GetObjectResult> {
        match std::mem::replace(&mut self.step, RoutedStep::Pull) {
            RoutedStep::Local => self.first_read(result.child()?),
            RoutedStep::Keep => {
                let kept = result.child::<bool, IoError>()?.unwrap_or(false);
                let earlier = self.held.take().ok_or(IoError::Unfinished)?;
                if !kept {
                    return self.finish_read(earlier);
                }
                let again = self.read_local();
                self.call(RoutedStep::Again, again)
            }
            RoutedStep::Again => self.finish_read(result.child()?),
            RoutedStep::Pull => Ok(Next::Done(
                result.child::<GetObjectResult, GetObjectError>()??,
            )),
            RoutedStep::User(read) => {
                if !result.child::<bool, IoError>()?.unwrap_or(false) {
                    return Err(GetObjectError::GetObjectFailed);
                }
                let holders = HolderReadOperation::new(*read, false, self.input.range.clone());
                self.call(RoutedStep::Holders, IoCall::child(holders))
            }
            RoutedStep::Pin(read) => {
                let mut read = *read;
                read.blob = pinned(result)?;
                Ok(Next::Done(read))
            }
            RoutedStep::Holders => {
                let found = result.child::<HolderRead, GetObjectError>()??;
                self.routed(found)
            }
        }
    }
}

impl GetRoutedOperation {
    pub fn new(
        input: GetObjectInput,
        restrictions: Option<Vec<PathRestriction>>,
        token: Option<TokenRead>,
    ) -> Self {
        Self {
            input,
            restrictions,
            token,
            held: None,
            step: RoutedStep::Local,
        }
    }

    fn read_local(&self) -> IoCall {
        IoCall::child(ReadLocalOperation::new(
            self.input.clone(),
            self.restrictions.clone(),
            self.token.clone(),
        ))
    }

    fn call(&mut self, step: RoutedStep, call: IoCall) -> Turn<GetObjectResult> {
        self.step = step;
        Ok(Next::Call(call))
    }

    /// A member of a distributed bucket receives references without a connector id; the one
    /// it read from the source may be kept, and a member that fills first serves from it.
    fn first_read(&mut self, result: Read) -> Turn<GetObjectResult> {
        let input = &self.input;
        let keep = match &result {
            Ok(read)
                if read.source_metadata.is_some()
                    && read.location.is_none()
                    && (read.source_binding.as_ref())
                        .is_some_and(|source| source.connector_id.is_none()) =>
            {
                (read.resolved_version_id.or(read.version_id)).map(|version_id| SourceKeep {
                    bucket: input.bucket.clone(),
                    key: input.key.clone(),
                    version_id,
                    group_id: input.group_id,
                    user_id: input.user_identity,
                    ranged: input.range.is_some(),
                })
            }
            _ => None,
        };
        match keep {
            Some(keep) => {
                self.held = Some(result);
                let keep = KeepReadOperation::new(keep);
                self.call(RoutedStep::Keep, IoCall::child(keep))
            }
            None => self.finish_read(result),
        }
    }

    fn finish_read(&mut self, result: Read) -> Turn<GetObjectResult> {
        let mut read = match result {
            Ok(read) => read,
            Err(GetObjectError::HeldElsewhere(held)) => {
                let request = pull_request(&self.input, self.restrictions.take(), *held);
                let pull = PullReadOperation::new(request);
                return self.call(RoutedStep::Pull, IoCall::child(pull));
            }
            Err(GetObjectError::BlobNotLocal {
                blake3,
                version_id,
                metadata,
                version_created_at,
                source_policies,
            }) => {
                let routed = RoutedRead {
                    user_id: self.input.user_identity,
                    realm_id: self.input.realm_id,
                    blake3,
                    version_id,
                    metadata,
                    version_created_at,
                    source_policies,
                    restrictions: self.restrictions.take(),
                };
                let user = LocalUserOperation::new(self.input.realm_id);
                return self.call(RoutedStep::User(Box::new(routed)), IoCall::child(user));
            }
            Err(error) => return Err(error),
        };
        let kept = (read.location.as_ref()).filter(|location| kept_copy(location));
        if let Some(path) = kept.map(|location| location.backend_path.clone()) {
            let blob = std::mem::replace(&mut read.blob, BackendStream::empty());
            return self.call(RoutedStep::Pin(Box::new(read)), pin_call(&path, blob));
        }
        Ok(Next::Done(read))
    }

    fn routed(&mut self, found: HolderRead) -> Turn<GetObjectResult> {
        let HolderRead::Blob(result) = found else {
            return Err(GetObjectError::GetObjectFailed);
        };
        Ok(Next::Done(*result))
    }
}

/// Reads a copy source like [`ReadLocalOperation`]; a record-only version of a distributed
/// bucket is read through a holder of its range under the caller's authority.
#[derive(Debug, PartialEq)]
pub struct ReadSourceOperation {
    input: GetObjectInput,
    restrictions: Option<Vec<PathRestriction>>,
    token: Option<TokenRead>,
    streamed: bool,
    pulling: bool,
}

impl Operation for ReadSourceOperation {
    type Output = GetObjectResult;
    type Error = GetObjectError;

    fn first(&mut self) -> Turn<GetObjectResult> {
        Ok(Next::Call(IoCall::child(ReadLocalOperation::new(
            self.input.clone(),
            self.restrictions.clone(),
            self.token.take(),
        ))))
    }

    fn next(&mut self, result: IoResult) -> Turn<GetObjectResult> {
        let read = result.child::<GetObjectResult, GetObjectError>()?;
        if self.pulling {
            return Ok(Next::Done(read?));
        }
        match read {
            Err(GetObjectError::HeldElsewhere(held)) => {
                let mut request = pull_request(&self.input, self.restrictions.take(), *held);
                request.streamed = self.streamed;
                self.pulling = true;
                Ok(Next::Call(IoCall::child(PullReadOperation::new(request))))
            }
            read => Ok(Next::Done(read?)),
        }
    }
}

impl ReadSourceOperation {
    pub fn new(
        input: GetObjectInput,
        restrictions: Option<Vec<PathRestriction>>,
        token: Option<TokenRead>,
    ) -> Self {
        Self {
            input,
            restrictions,
            token,
            streamed: false,
            pulling: false,
        }
    }

    /// For a copy with `conditions`: they are checked on the answer, so no byte is kept before.
    pub fn under(mut self, conditions: &CopySourceConditions) -> Self {
        self.streamed = *conditions != CopySourceConditions::default();
        self
    }
}

/// Reads the local copy; with a token, a locked or pending version is read with the object key
/// that a grant of the credential opens.
#[derive(Debug, PartialEq)]
pub struct ReadLocalOperation {
    input: GetObjectInput,
    restrictions: Option<Vec<PathRestriction>>,
    token: Option<TokenRead>,
    step: LocalStep,
}

#[derive(Debug, PartialEq)]
enum LocalStep {
    Get,
    Object,
    Read,
}

impl Operation for ReadLocalOperation {
    type Output = GetObjectResult;
    type Error = GetObjectError;

    fn first(&mut self) -> Turn<GetObjectResult> {
        let get = GetObjectOperation::new(self.input.clone())
            .with_restrictions(self.restrictions.clone())
            .with_token(self.token.is_some());
        Ok(Next::Call(IoCall::child(get)))
    }

    fn next(&mut self, result: IoResult) -> Turn<GetObjectResult> {
        match self.step {
            LocalStep::Get => {
                let read = result.child::<GetObjectResult, GetObjectError>()?;
                let Some(token) = self.token.as_ref() else {
                    return Ok(Next::Done(read?));
                };
                match read {
                    Err(GetObjectError::PendingContent(_))
                    | Err(GetObjectError::ConversionError(ConversionError::BucketKey(
                        BucketKeyError::Locked(_),
                    ))) => {}
                    read => return Ok(Next::Done(read?)),
                }
                let open = TokenObjectOperation::new(self.input.clone(), &token.credential);
                self.step = LocalStep::Object;
                Ok(Next::Call(IoCall::child(open)))
            }
            LocalStep::Object => {
                let (input, private) =
                    result.child::<(GetObjectInput, SharedSecret), GetObjectError>()??;
                let limits = self
                    .token
                    .as_ref()
                    .ok_or(IoError::Unfinished)?
                    .limits
                    .clone();
                let read =
                    ReadObjectOperation::new(input, self.restrictions.take(), private, &limits);
                self.step = LocalStep::Read;
                Ok(Next::Call(IoCall::child(read)))
            }
            LocalStep::Read => Ok(Next::Done(
                result.child::<GetObjectResult, GetObjectError>()??,
            )),
        }
    }
}

impl ReadLocalOperation {
    pub fn new(
        input: GetObjectInput,
        restrictions: Option<Vec<PathRestriction>>,
        token: Option<TokenRead>,
    ) -> Self {
        Self {
            input,
            restrictions,
            token,
            step: LocalStep::Get,
        }
    }
}

/// Reads a version with the object key of a request header; without a version id, the current
/// version is pinned first.
#[derive(Debug, PartialEq)]
pub struct KeyedReadOperation {
    input: GetObjectInput,
    restrictions: Option<Vec<PathRestriction>>,
    private: Option<SharedSecret>,
    limits: RoCrateLimits,
    reading: bool,
}

impl Operation for KeyedReadOperation {
    type Output = GetObjectResult;
    type Error = GetObjectError;

    fn first(&mut self) -> Turn<GetObjectResult> {
        match self.input.version_id {
            Some(_) => self.read(),
            None => Ok(Next::Call(head_call(&self.input))),
        }
    }

    fn next(&mut self, result: IoResult) -> Turn<GetObjectResult> {
        if self.reading {
            return Ok(Next::Done(
                result.child::<GetObjectResult, GetObjectError>()??,
            ));
        }
        self.input.version_id = Some(head_version(result)?);
        self.read()
    }
}

impl KeyedReadOperation {
    pub fn new(
        input: GetObjectInput,
        restrictions: Option<Vec<PathRestriction>>,
        private: SharedSecret,
        limits: &RoCrateLimits,
    ) -> Self {
        Self {
            input,
            restrictions,
            private: Some(private),
            limits: limits.clone(),
            reading: false,
        }
    }

    fn read(&mut self) -> Turn<GetObjectResult> {
        let private = self.private.take().ok_or(IoError::Unfinished)?;
        self.reading = true;
        Ok(Next::Call(IoCall::child(ReadObjectOperation::new(
            self.input.clone(),
            self.restrictions.take(),
            private,
            &self.limits,
        ))))
    }
}

/// Reads a pinned version with an object key; a pending version is promoted under that key once.
#[derive(Debug, PartialEq)]
pub struct ReadObjectOperation {
    input: GetObjectInput,
    restrictions: Option<Vec<PathRestriction>>,
    private: SharedSecret,
    limits: RoCrateLimits,
    promoted: bool,
    step: ObjectStep,
}

#[derive(Debug, PartialEq)]
enum ObjectStep {
    Envelope,
    Get(Box<ObjectEnvelope>, ArchiveKey),
    Admit(ArchiveKey),
    Promote,
}

impl Operation for ReadObjectOperation {
    type Output = GetObjectResult;
    type Error = GetObjectError;

    fn first(&mut self) -> Turn<GetObjectResult> {
        self.read_envelope()
    }

    fn next(&mut self, result: IoResult) -> Turn<GetObjectResult> {
        match std::mem::replace(&mut self.step, ObjectStep::Promote) {
            ObjectStep::Envelope => {
                let read = result.child::<(ObjectEnvelope, EnvelopeArchive), AbeError>()?;
                let (envelope, mapping) = read?;
                self.read_with(envelope, mapping)
            }
            ObjectStep::Get(envelope, mapped) => self.read_done(*envelope, mapped, result.child()?),
            ObjectStep::Admit(archive) => self.admitted(archive, result.event()?),
            ObjectStep::Promote => {
                result.child::<(), GetObjectError>()??;
                self.read_envelope()
            }
        }
    }
}

impl ReadObjectOperation {
    pub fn new(
        input: GetObjectInput,
        restrictions: Option<Vec<PathRestriction>>,
        private: SharedSecret,
        limits: &RoCrateLimits,
    ) -> Self {
        Self {
            input,
            restrictions,
            private,
            limits: limits.clone(),
            promoted: false,
            step: ObjectStep::Envelope,
        }
    }

    fn read_envelope(&mut self) -> Turn<GetObjectResult> {
        let version = self.input.version_id.ok_or(GetObjectError::NoSuchVersion)?;
        let input = &self.input;
        let read = EnvelopeOperation::new(input.bucket.clone(), input.key.clone(), version);
        self.step = ObjectStep::Envelope;
        Ok(Next::Call(IoCall::child(read)))
    }

    fn read_with(
        &mut self,
        envelope: ObjectEnvelope,
        mapping: EnvelopeArchive,
    ) -> Turn<GetObjectResult> {
        let archive = mapping.archive.clone();
        let get = GetObjectOperation::new(self.input.clone())
            .with_restrictions(self.restrictions.clone())
            .with_object(envelope.clone(), mapping, self.private.clone());
        self.step = ObjectStep::Get(Box::new(envelope), archive);
        Ok(Next::Call(IoCall::child(get)))
    }

    fn read_done(
        &mut self,
        envelope: ObjectEnvelope,
        mapped: ArchiveKey,
        read: Read,
    ) -> Turn<GetObjectResult> {
        let archive = match read {
            Err(GetObjectError::PendingContent(archive)) if !self.promoted && archive == mapped => {
                archive
            }
            read => return Ok(Next::Done(read?)),
        };
        self.promoted = true;
        let admit = AbeEffect::Admit {
            envelope,
            archive: archive.clone(),
            private: self.private.clone(),
        };
        self.step = ObjectStep::Admit(archive);
        Ok(Next::Call(
            Effect::blob(BlobEffect::Abe(Box::new(admit))).into(),
        ))
    }

    fn admitted(&mut self, archive: ArchiveKey, event: Event) -> Turn<GetObjectResult> {
        let lease = match event.into_blob() {
            Ok(BlobEvent::ReadAdmitted { lease }) => lease,
            Ok(BlobEvent::Error(BlobError::Abe(error))) => return Err(error.into()),
            Ok(BlobEvent::Error(BlobError::BucketKey(error))) => {
                return Err(locked(error));
            }
            _ => return Err(GetObjectError::GetObjectFailed),
        };
        let origin = (self.input.realm_id, self.input.node_id);
        let promote = PromoteLeasedOperation::new(origin, archive, lease, &self.limits);
        self.step = ObjectStep::Promote;
        Ok(Next::Call(IoCall::child(promote)))
    }
}

/// Promotes a pending archive under a read lease, as an unlock would.
#[derive(Debug, PartialEq)]
pub(super) struct PromoteLeasedOperation {
    origin: (RealmId, NodeId),
    archive: ArchiveKey,
    lease: Option<ReadLease>,
    limits: RoCrateLimits,
    /// A rejected archive is being dropped; the read fails either way.
    dropping: bool,
}

impl Operation for PromoteLeasedOperation {
    type Output = ();
    type Error = GetObjectError;

    fn first(&mut self) -> Turn<()> {
        let (realm_id, node_id) = self.origin;
        let lease = self.lease.take().ok_or(IoError::Unfinished)?;
        let promote = PromotePendingOperation::new(
            self.archive.clone(),
            realm_id,
            node_id,
            self.limits.clone(),
        );
        Ok(Next::Call(IoCall::child(promote.with_lease(lease))))
    }

    fn next(&mut self, result: IoResult) -> Turn<()> {
        if self.dropping {
            (result.child::<usize, PromoteError>()?)
                .map_err(|_| GetObjectError::GetObjectFailed)?;
            return Err(GetObjectError::GetObjectFailed);
        }
        let archive = self.archive.clone();
        match result.child::<Promotion, PromoteError>()? {
            Err(PromoteError::Blob(BlobError::IntegrityCheckFailed(reason))) => self.drop_archive(
                DropReceivedOperation::rejected(archive, self.origin, reason),
            ),
            Err(PromoteError::Blob(BlobError::UnknownBackend(_))) => {
                Err(GetObjectError::BackendMissing(archive.backend))
            }
            Err(error) => {
                warn!(error = %error, "Token promotion of a pending version failed");
                Err(GetObjectError::GetObjectFailed)
            }
            Ok(Promotion::Promoted { .. } | Promotion::Gone) => Ok(Next::Done(())),
            Ok(Promotion::AwaitingKey(_)) => Err(GetObjectError::GetObjectFailed),
            Ok(Promotion::Mismatch { claimed }) => self.drop_archive(
                DropReceivedOperation::mismatched(archive, claimed, self.origin),
            ),
        }
    }
}

impl PromoteLeasedOperation {
    pub(super) fn new(
        origin: (RealmId, NodeId),
        archive: ArchiveKey,
        lease: ReadLease,
        limits: &RoCrateLimits,
    ) -> Self {
        Self {
            origin,
            archive,
            lease: Some(lease),
            limits: limits.clone(),
            dropping: false,
        }
    }

    fn drop_archive(&mut self, drop: DropReceivedOperation) -> Turn<()> {
        self.dropping = true;
        Ok(Next::Call(IoCall::child(drop)))
    }
}

/// Resolves complete object facts without transferring holder bytes.
#[derive(Debug, PartialEq)]
pub struct ObjectInfoOperation {
    input: GetObjectInput,
    restrictions: Option<Vec<PathRestriction>>,
    step: InfoStep,
}

#[derive(Debug, PartialEq)]
enum InfoStep {
    Get,
    User(Box<RoutedRead>),
    Holders,
}

impl Operation for ObjectInfoOperation {
    type Output = ObjectInfo;
    type Error = GetObjectError;

    fn first(&mut self) -> Turn<ObjectInfo> {
        if self.input.range.is_some() {
            return Err(GetObjectError::InvalidRange);
        }
        let get = GetObjectOperation::new(self.input.clone())
            .with_restrictions(self.restrictions.clone());
        Ok(Next::Call(IoCall::child(get)))
    }

    fn next(&mut self, result: IoResult) -> Turn<ObjectInfo> {
        match std::mem::replace(&mut self.step, InfoStep::Holders) {
            InfoStep::Get => self.got(result.child()?),
            InfoStep::User(read) => {
                // Elsewhere than on a User node a missing local blob is a fault.
                if !result.child::<bool, IoError>()?.unwrap_or(false) {
                    return Err(GetObjectError::BlobNotLocal {
                        blake3: read.blake3,
                        version_id: read.version_id,
                        metadata: read.metadata,
                        version_created_at: read.version_created_at,
                        source_policies: read.source_policies,
                    });
                }
                let holders = HolderReadOperation::new(*read, true, None);
                Ok(Next::Call(IoCall::child(holders)))
            }
            InfoStep::Holders => match result.child::<HolderRead, GetObjectError>()?? {
                HolderRead::Info(info) => Ok(Next::Done(*info)),
                HolderRead::Blob(_) => Err(GetObjectError::GetObjectFailed),
            },
        }
    }
}

impl ObjectInfoOperation {
    pub fn new(input: GetObjectInput, restrictions: Option<Vec<PathRestriction>>) -> Self {
        Self {
            input,
            restrictions,
            step: InfoStep::Get,
        }
    }

    fn got(&mut self, read: Read) -> Turn<ObjectInfo> {
        match read {
            Ok(result) => Ok(Next::Done(result.info)),
            Err(GetObjectError::HeldElsewhere(held)) => Ok(Next::Done(held.info())),
            Err(GetObjectError::BlobNotLocal {
                blake3,
                version_id,
                metadata,
                version_created_at,
                source_policies,
            }) => {
                let routed = RoutedRead {
                    user_id: self.input.user_identity,
                    realm_id: self.input.realm_id,
                    blake3,
                    version_id,
                    metadata,
                    version_created_at,
                    source_policies,
                    restrictions: self.restrictions.take(),
                };
                self.step = InfoStep::User(Box::new(routed));
                let user = LocalUserOperation::new(self.input.realm_id);
                Ok(Next::Call(IoCall::child(user)))
            }
            Err(error) => Err(error),
        }
    }
}

/// Keeps a reference's bytes. Outputs `true` once they are kept before the read is served.
#[derive(Debug, PartialEq)]
struct KeepReadOperation {
    keep: Option<SourceKeep>,
    starting: bool,
}

impl Operation for KeepReadOperation {
    type Output = bool;
    type Error = IoError;

    fn first(&mut self) -> Result<Next<bool>, IoError> {
        let keep = self.keep.take().ok_or(IoError::Unfinished)?;
        Ok(Next::Call(IoCall::child(KeepFirstOperation::new(keep))))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<bool>, IoError> {
        if self.starting {
            result.event()?;
            return Ok(Next::Done(false));
        }
        match result.child::<KeepStart, IoError>()? {
            Ok(KeepStart::Settled(kept)) => Ok(Next::Done(kept)),
            Ok(KeepStart::Background(source)) => {
                self.starting = true;
                Ok(Next::Call(IoCall::background(source)))
            }
            Err(_) => Ok(Next::Done(false)),
        }
    }
}

impl KeepReadOperation {
    fn new(keep: SourceKeep) -> Self {
        Self {
            keep: Some(keep),
            starting: false,
        }
    }
}

/// Reads through the holders and starts the fill the read asks for beside it.
#[derive(Debug, PartialEq)]
struct PullReadOperation {
    request: Option<PullRequest>,
    read: Option<GetObjectResult>,
}

impl Operation for PullReadOperation {
    type Output = GetObjectResult;
    type Error = GetObjectError;

    fn first(&mut self) -> Turn<GetObjectResult> {
        let request = self.request.take().ok_or(IoError::Unfinished)?;
        Ok(Next::Call(IoCall::child(PullThroughOperation::new(
            request,
        ))))
    }

    fn next(&mut self, result: IoResult) -> Turn<GetObjectResult> {
        if let Some(read) = self.read.take() {
            result.event()?;
            return Ok(Next::Done(read));
        }
        let pulled = result.child::<Pulled, GetObjectError>()??;
        let Some(fill) = pulled.fill else {
            return Ok(Next::Done(pulled.result));
        };
        self.read = Some(pulled.result);
        Ok(Next::Call(IoCall::background(fill)))
    }
}

impl PullReadOperation {
    fn new(request: PullRequest) -> Self {
        Self {
            request: Some(request),
            read: None,
        }
    }
}

/// Pins the version and opens its object key with a grant of the credential that covers it.
#[derive(Debug, PartialEq)]
struct TokenObjectOperation {
    input: Option<GetObjectInput>,
    credential: TokenCredential,
    step: TokenStep,
}

#[derive(Debug, PartialEq)]
enum TokenStep {
    Head,
    Envelope,
    Grants(Box<ObjectEnvelope>),
}

impl Operation for TokenObjectOperation {
    type Output = (GetObjectInput, SharedSecret);
    type Error = GetObjectError;

    fn first(&mut self) -> Turn<(GetObjectInput, SharedSecret)> {
        match self.input()?.version_id {
            Some(version) => self.read_envelope(version),
            None => Ok(Next::Call(head_call(self.input()?))),
        }
    }

    fn next(&mut self, result: IoResult) -> Turn<(GetObjectInput, SharedSecret)> {
        match std::mem::replace(&mut self.step, TokenStep::Head) {
            TokenStep::Head => {
                let version = head_version(result)?;
                if let Some(input) = self.input.as_mut() {
                    input.version_id = Some(version);
                }
                self.read_envelope(version)
            }
            TokenStep::Envelope => {
                let read = result.child::<(ObjectEnvelope, EnvelopeArchive), AbeError>()?;
                self.read_grants(read?.0)
            }
            TokenStep::Grants(envelope) => self.open(&envelope, result.page()?.0),
        }
    }
}

impl TokenObjectOperation {
    fn new(input: GetObjectInput, credential: &TokenCredential) -> Self {
        Self {
            input: Some(input),
            credential: credential.clone(),
            step: TokenStep::Head,
        }
    }

    fn input(&self) -> Result<&GetObjectInput, IoError> {
        self.input.as_ref().ok_or(IoError::Unfinished)
    }

    fn read_envelope(&mut self, version: Ulid) -> Turn<(GetObjectInput, SharedSecret)> {
        let input = self.input()?;
        let read = EnvelopeOperation::new(input.bucket.clone(), input.key.clone(), version);
        self.step = TokenStep::Envelope;
        Ok(Next::Call(IoCall::child(read)))
    }

    fn read_grants(&mut self, envelope: ObjectEnvelope) -> Turn<(GetObjectInput, SharedSecret)> {
        let key = envelope.context.parameters.key;
        let user = self.input()?.user_identity.to_storage_key();
        let page = IoCall::Page {
            space: ABE_GRANT_KEYSPACE,
            prefix: [&key.bucket_id.to_bytes()[..], &user].concat().into(),
            after: None,
            limit: MAX_REQUESTS + 1,
        };
        self.step = TokenStep::Grants(Box::new(envelope));
        Ok(Next::Call(page))
    }

    fn open(
        &mut self,
        envelope: &ObjectEnvelope,
        rows: Vec<(Key, Value)>,
    ) -> Turn<(GetObjectInput, SharedSecret)> {
        let input = self.input.take().ok_or(IoError::Unfinished)?;
        let credential = &self.credential;
        let mut error = locked(BucketKeyError::Locked(
            envelope.context.parameters.key.bucket_id,
        ));
        for (_, value) in rows {
            let Ok(grant) = KeyGrant::from_bytes(&value) else {
                continue;
            };
            let request = &grant.context.request;
            if request.credential_id.as_deref() != Some(credential.access_key.as_str())
                || request.parameters != envelope.context.parameters
                || !request.epochs.contains(&envelope.context.epoch)
                || !request.covers(&input.key)
            {
                continue;
            }
            match grant.open_object(credential.token.bytes(), envelope) {
                Ok(private) => return Ok(Next::Done((input, private))),
                Err(AbeError::WrongKey) => error = locked(BucketKeyError::InvalidToken),
                Err(other) => error = other.into(),
            }
        }
        Err(error)
    }
}

/// Asks the holders of a blob one after another for its bytes or only its facts.
#[derive(Debug, PartialEq)]
struct HolderReadOperation {
    read: Option<RoutedRead>,
    metadata_only: bool,
    range: Option<ObjectRangeRequest>,
    resolved: Option<ResolvedObjectRange>,
    full_size: Option<u64>,
    current: Option<NodeId>,
    holders: VecDeque<NodeId>,
    summary: Option<MultipartObjectSummary>,
    failures: HolderFailures,
    step: HolderStep,
}

#[derive(Debug, PartialEq)]
enum HolderStep {
    Node,
    Holders,
    Summary,
    Read,
}

impl Operation for HolderReadOperation {
    type Output = HolderRead;
    type Error = GetObjectError;

    fn first(&mut self) -> Turn<HolderRead> {
        Ok(Next::Call(Effect::Net(NetEffect::LocalNode).into()))
    }

    fn next(&mut self, result: IoResult) -> Turn<HolderRead> {
        match self.step {
            HolderStep::Node => {
                let Event::Net(NetEvent::LocalNode(Some(node))) = result.event()? else {
                    return Err(GetObjectError::GetObjectFailed);
                };
                let read = self.read()?;
                let holders = GetHoldersOperation::new(read.blake3, read.realm_id, node);
                self.step = HolderStep::Holders;
                Ok(Next::Call(IoCall::child(holders)))
            }
            HolderStep::Holders => {
                let holders = (result.child::<Vec<NodeId>, GetHoldersError>()?)
                    .map_err(|_| GetObjectError::GetObjectFailed)?;
                self.holders = holders.into();
                self.read_summary()
            }
            HolderStep::Summary => {
                self.summary =
                    summary_from_value(result.value()?).map_err(|error| match error {
                        LookupError::Conversion(error) => GetObjectError::ConversionError(error),
                        _ => GetObjectError::GetObjectFailed,
                    })?;
                self.next_holder()
            }
            HolderStep::Read => self.answered(result.child()?),
        }
    }
}

impl HolderReadOperation {
    fn new(read: RoutedRead, metadata_only: bool, range: Option<ObjectRangeRequest>) -> Self {
        Self {
            read: Some(read),
            metadata_only,
            range,
            resolved: None,
            full_size: None,
            current: None,
            holders: VecDeque::new(),
            summary: None,
            failures: HolderFailures::default(),
            step: HolderStep::Node,
        }
    }

    fn probing(&self) -> bool {
        self.metadata_only || (self.range.is_some() && self.resolved.is_none())
    }

    fn read(&self) -> Result<&RoutedRead, IoError> {
        self.read.as_ref().ok_or(IoError::Unfinished)
    }

    /// The local version owns multipart facts even when another holder supplies bytes.
    fn read_summary(&mut self) -> Turn<HolderRead> {
        let Some(version_id) = self.read()?.version_id else {
            return self.next_holder();
        };
        let key = MultipartObjectKey::summary(version_id)
            .to_bytes()
            .map_err(GetObjectError::ConversionError)?;
        self.step = HolderStep::Summary;
        Ok(Next::Call(read_row(OBJECT_METADATA_KEYSPACE, key)))
    }

    fn next_holder(&mut self) -> Turn<HolderRead> {
        let Some(holder) = self.holders.pop_front() else {
            return Err(self.failures.into_error());
        };
        self.current = Some(holder);
        let read = self.read()?;
        let request = BaoReadRequest {
            auth_context: AuthContext {
                user_id: read.user_id,
                realm_id: read.realm_id,
                path_restrictions: read.restrictions.clone(),
                session: None,
            },
            realm_id: read.realm_id,
            target: BaoReadTarget::Blake3(read.blake3),
            expected_blake3: Some(read.blake3),
            metadata_only: self.probing(),
            destination: None,
            known_refs: Vec::new(),
            range: self.resolved.as_ref().map(|range| range.range.clone()),
            disallow_encrypted: false,
        };
        self.step = HolderStep::Read;
        let managed = ManagedReadOperation::new(holder, request);
        Ok(Next::Call(IoCall::child(managed)))
    }

    fn answered(&mut self, answer: Result<BaoReadOutput, BaoReadError>) -> Turn<HolderRead> {
        if self.probing() {
            return match answer {
                Ok(BaoReadOutput::Metadata {
                    size, etag, hashes, ..
                }) if self.metadata_only => {
                    let summary = self.summary.take();
                    let info = routed_info(self.read()?, size, etag, hashes, summary);
                    Ok(Next::Done(HolderRead::Info(Box::new(info))))
                }
                Ok(BaoReadOutput::Metadata { size, .. }) => {
                    let range = self.range.as_ref().ok_or(IoError::Unfinished)?;
                    self.resolved = Some(range.resolve(size)?);
                    self.full_size = Some(size);
                    if let Some(holder) = self.current.take() {
                        self.holders.push_front(holder);
                    }
                    self.next_holder()
                }
                Ok(BaoReadOutput::Stream { .. } | BaoReadOutput::Authorized) => {
                    self.failures.unavailable = true;
                    self.next_holder()
                }
                Err(error) => {
                    self.failures.record(error);
                    self.next_holder()
                }
            };
        }
        match self.failures.consider(answer) {
            Some(BaoReadOutput::Stream {
                blob,
                size,
                etag,
                hashes,
                ..
            }) => {
                let read = self.read.take().ok_or(IoError::Unfinished)?;
                let summary = self.summary.take();
                let total = self.full_size.unwrap_or(size);
                let mut result = routed_result(read, blob, total, etag, hashes, summary);
                result.resolved_range = self.resolved.take();
                Ok(Next::Done(HolderRead::Blob(Box::new(result))))
            }
            _ => self.next_holder(),
        }
    }
}

/// What the holders gave a routed read.
#[derive(Debug, PartialEq)]
enum HolderRead {
    Blob(Box<GetObjectResult>),
    Info(Box<ObjectInfo>),
}

fn pull_request(
    input: &GetObjectInput,
    restrictions: Option<Vec<PathRestriction>>,
    held: HeldElsewhere,
) -> PullRequest {
    PullRequest {
        bucket: input.bucket.clone(),
        key: input.key.clone(),
        range: input.range.clone(),
        auth: AuthContext {
            user_id: input.user_identity,
            realm_id: input.realm_id,
            path_restrictions: restrictions,
            session: None,
        },
        held,
        streamed: false,
    }
}

fn head_call(input: &GetObjectInput) -> IoCall {
    IoCall::child(HeadObjectOperation::new(HeadObjectInput {
        bucket: input.bucket.clone(),
        key: input.key.clone(),
        version_id: None,
    }))
}

/// The current version a head names.
fn head_version(result: IoResult) -> Result<Ulid, GetObjectError> {
    let head = (result.child::<HeadObjectResult, HeadObjectError>()?)
        .map_err(|_| GetObjectError::GetObjectFailed)?;
    (head.resolved_version_id.or(head.version_id)).ok_or(GetObjectError::NoSuchKey)
}

/// Holder hashes describe the bytes; the local version describes logical multipart facts.
fn routed_result(
    read: RoutedRead,
    blob: BackendStream<Result<Bytes, StreamError>>,
    size: u64,
    etag: Option<String>,
    hashes: HashMap<String, Vec<u8>>,
    summary: Option<MultipartObjectSummary>,
) -> GetObjectResult {
    let info = routed_info(&read, size, etag, hashes, summary);
    GetObjectResult {
        blob,
        location: None,
        metadata: read.metadata,
        info,
        source_metadata: None,
        source_binding: None,
        last_refresh: None,
        version_id: read.version_id,
        resolved_version_id: read.version_id,
        resolved_range: None,
        source_policies: read.source_policies,
        served_source: None,
        reference_bound: true,
        holder_encrypted: false,
    }
}

pub(super) fn routed_info(
    read: &RoutedRead,
    size: u64,
    etag: Option<String>,
    hashes: HashMap<String, Vec<u8>>,
    summary: Option<MultipartObjectSummary>,
) -> ObjectInfo {
    let (checksum_type, composite_hashes, part_count) = match summary {
        Some(summary) => (
            summary.checksum_type,
            summary.composite_hashes,
            Some(summary.part_count),
        ),
        None => (MultipartChecksumType::FullObject, HashMap::new(), None),
    };
    ObjectInfo {
        size,
        version_created_at: read.version_created_at,
        etag,
        checksum_type,
        hashes,
        composite_hashes,
        part_count,
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;
    use aruna_core::calls::ChildOutcome;
    use aruna_core::effects::StorageEffect;
    use aruna_core::events::StorageEvent;
    use aruna_core::structs::checksum::{HASH_MD5, HASH_SHA256};
    use aruna_runner::driver::drive;
    use futures_util::stream;

    /// The bucket whose copy a holder reports locked.
    fn bucket_id() -> Ulid {
        Ulid::from_bytes([4; 16])
    }

    fn input() -> GetObjectInput {
        let realm_id = RealmId::from_bytes([1; 32]);
        GetObjectInput {
            bucket: "bucket".to_string(),
            key: "key".to_string(),
            version_id: None,
            range: None,
            group_id: Ulid::from_bytes([2; 16]),
            user_identity: UserId::local(Ulid::from_bytes([3; 16]), realm_id),
            realm_id,
            node_id: iroh::SecretKey::from_bytes(&[4; 32]).public(),
        }
    }

    fn failed_read(error: GetObjectError) -> IoResult {
        let read: Read = Err(error);
        IoResult::Child(ChildOutcome::new(read))
    }

    // An archive that waits for its first read names its missing backend, too.
    #[test]
    fn names_archive_backend() {
        use aruna_core::structs::storage::blob::BackendRef;
        use aruna_core::structs::storage::encryption::BucketKeyRef;
        let (id, tape) = (bucket_id(), BackendRef::Node("tape".to_string()));
        let archive = ArchiveKey::new(id, tape.clone());
        let key = BucketKeyRef::new(id, 1);
        let lease = ReadLease::new(key, archive.clone(), id, std::sync::Arc::new(()));
        let origin = (input().realm_id, input().node_id);
        let mut promote =
            PromoteLeasedOperation::new(origin, archive, lease, &RoCrateLimits::default());
        promote.first().unwrap();
        let unknown = BlobError::UnknownBackend("node:tape".to_string());
        let failed: Result<Promotion, PromoteError> = Err(PromoteError::Blob(unknown));
        let answer = promote.next(IoResult::Child(ChildOutcome::new(failed)));
        assert_eq!(answer, Err(GetObjectError::BackendMissing(tape)));
    }

    #[test]
    fn local_error_returned() {
        let mut read = ReadLocalOperation::new(input(), None, None);
        assert!(matches!(read.first(), Ok(Next::Call(IoCall::Child(_)))));
        let answer = read.next(failed_read(GetObjectError::NoSuchKey));
        assert_eq!(answer, Err(GetObjectError::NoSuchKey));
    }

    #[test]
    fn routed_error_returned() {
        let mut read = GetRoutedOperation::new(input(), None, None);
        read.first().unwrap();
        let answer = read.next(failed_read(GetObjectError::NoSuchVersion));
        assert_eq!(answer, Err(GetObjectError::NoSuchVersion));
    }

    #[test]
    fn ranged_info_refused() {
        let mut request = input();
        request.range = Some(ObjectRangeRequest::Start { start: 0 });
        let mut info = ObjectInfoOperation::new(request, None);
        assert_eq!(info.first(), Err(GetObjectError::InvalidRange));
    }

    #[test]
    fn info_error_returned() {
        let mut info = ObjectInfoOperation::new(input(), None);
        info.first().unwrap();
        let answer = info.next(failed_read(GetObjectError::NoSuchKey));
        assert_eq!(answer, Err(GetObjectError::NoSuchKey));
    }

    #[test]
    fn source_error_returned() {
        let mut read = ReadSourceOperation::new(input(), None, None);
        read.first().unwrap();
        let answer = read.next(failed_read(GetObjectError::DeleteMarker));
        assert_eq!(answer, Err(GetObjectError::DeleteMarker));
    }

    #[test]
    fn keyed_read_pins() {
        let private = SharedSecret::new(aruna_core::compute::SecretBytes::new(vec![6; 32]));
        let limits = RoCrateLimits::default();
        let mut read = KeyedReadOperation::new(input(), None, private, &limits);
        assert!(matches!(read.first(), Ok(Next::Call(IoCall::Child(_)))));
        let missing: Result<HeadObjectResult, HeadObjectError> = Err(HeadObjectError::NoSuchKey);
        let answer = read.next(IoResult::Child(ChildOutcome::new(missing)));
        assert_eq!(answer, Err(GetObjectError::GetObjectFailed));
    }

    #[test]
    fn keep_failure_continues() {
        let keep = SourceKeep {
            bucket: "bucket".to_string(),
            key: "key".to_string(),
            version_id: Ulid::from_bytes([7; 16]),
            group_id: Ulid::from_bytes([2; 16]),
            user_id: input().user_identity,
            ranged: false,
        };
        let mut read = KeepReadOperation::new(keep);
        read.first().unwrap();
        let failed: Result<KeepStart, IoError> = Err(IoError::Unfinished);
        let answer = read.next(IoResult::Child(ChildOutcome::new(failed)));
        assert_eq!(answer, Ok(Next::Done(false)));
    }

    #[test]
    fn settled_keep_answers() {
        let keep = SourceKeep {
            bucket: "bucket".to_string(),
            key: "key".to_string(),
            version_id: Ulid::from_bytes([7; 16]),
            group_id: Ulid::from_bytes([2; 16]),
            user_id: input().user_identity,
            ranged: true,
        };
        let mut read = KeepReadOperation::new(keep);
        read.first().unwrap();
        let settled: Result<KeepStart, IoError> = Ok(KeepStart::Settled(true));
        let answer = read.next(IoResult::Child(ChildOutcome::new(settled)));
        assert_eq!(answer, Ok(Next::Done(true)));
    }

    #[test]
    fn unknown_node_fails() {
        let read = RoutedRead {
            user_id: input().user_identity,
            realm_id: input().realm_id,
            blake3: [5; 32],
            version_id: None,
            metadata: HashMap::new(),
            version_created_at: None,
            source_policies: Vec::new(),
            restrictions: None,
        };
        let mut holders = HolderReadOperation::new(read, true, None);
        holders.first().unwrap();
        let none = Event::Net(NetEvent::LocalNode(None));
        let answer = holders.next(IoResult::Event(Box::new(none)));
        assert_eq!(answer, Err(GetObjectError::GetObjectFailed));
    }

    // A holder-backed read with no serving holder keeps infrastructure failure
    // and integrity failure distinct from genuine absence.
    #[test]
    fn failure_causes_preserved() {
        let mut unavailable = HolderFailures::default();
        unavailable.record(BaoReadError::Refused(BaoReadRefusal::BackendFailure));
        assert_eq!(unavailable.into_error(), GetObjectError::HoldersUnavailable);

        let mut integrity = HolderFailures::default();
        integrity.record(BaoReadError::Refused(BaoReadRefusal::HashMismatch));
        assert_eq!(
            integrity.into_error(),
            GetObjectError::HolderIntegrityFailure
        );

        let mut denied = HolderFailures::default();
        denied.record(BaoReadError::Refused(BaoReadRefusal::ReadDenied));
        assert_eq!(denied.into_error(), GetObjectError::HolderAccessDenied);

        let mut governed = HolderFailures::default();
        governed.record(BaoReadError::GovernedUnavailable);
        assert_eq!(governed.into_error(), GetObjectError::GovernedUnavailable);

        let mut absent = HolderFailures::default();
        absent.record(BaoReadError::Refused(BaoReadRefusal::NotFound));
        assert_eq!(absent.into_error(), GetObjectError::NoSuchKey);

        let mut mixed = HolderFailures::default();
        mixed.record(BaoReadError::Refused(BaoReadRefusal::NotFound));
        mixed.record(BaoReadError::Refused(BaoReadRefusal::BackendFailure));
        assert_eq!(mixed.into_error(), GetObjectError::HoldersUnavailable);

        let mut metadata_only = HolderFailures::default();
        (metadata_only.contacted, metadata_only.metadata_only) = (true, true);
        assert_eq!(
            metadata_only.into_error(),
            GetObjectError::HoldersUnavailable
        );

        assert_eq!(
            HolderFailures::default().into_error(),
            GetObjectError::HoldersUnavailable
        );
    }

    #[test]
    fn failure_priority_stable() {
        let cases = [
            (
                vec![
                    BaoReadError::Refused(BaoReadRefusal::BackendFailure),
                    BaoReadError::Refused(BaoReadRefusal::ReadDenied),
                ],
                GetObjectError::HolderAccessDenied,
            ),
            (
                vec![
                    BaoReadError::Refused(BaoReadRefusal::ReadDenied),
                    BaoReadError::Refused(BaoReadRefusal::HashMismatch),
                ],
                GetObjectError::HolderIntegrityFailure,
            ),
            (
                vec![
                    BaoReadError::Refused(BaoReadRefusal::HashMismatch),
                    BaoReadError::GovernedUnavailable,
                ],
                GetObjectError::GovernedUnavailable,
            ),
        ];

        for (errors, expected) in cases {
            let mut failures = HolderFailures::default();
            for error in errors {
                failures.record(error);
            }
            assert_eq!(failures.into_error(), expected);
        }
    }

    #[test]
    fn transient_then_success() {
        let mut failures = HolderFailures::default();
        assert!(
            failures
                .consider(Err(BaoReadError::Refused(BaoReadRefusal::BackendFailure)))
                .is_none()
        );
        let served = failures.consider(Ok(crate::replication::bao_read::BaoReadOutput::Stream {
            blob: BackendStream::new(stream::iter(Vec::<Result<Bytes, std::io::Error>>::new())),
            size: 0,
            blake3: [9u8; 32],
            etag: None,
            hashes: HashMap::new(),
            policies: Vec::new(),
            encrypted: false,
        }));

        assert!(matches!(
            served,
            Some(crate::replication::bao_read::BaoReadOutput::Stream { .. })
        ));
    }

    #[test]
    fn routed_facts_preserved() {
        let version_created_at = SystemTime::UNIX_EPOCH + Duration::from_secs(12);
        let read = RoutedRead {
            user_id: UserId::nil(RealmId::from_bytes([3u8; 32])),
            realm_id: RealmId::from_bytes([3u8; 32]),
            blake3: [9u8; 32],
            version_id: Some(Ulid::from(7u128)),
            metadata: HashMap::new(),
            version_created_at: Some(version_created_at),
            source_policies: Vec::new(),
            restrictions: None,
        };
        let hashes = HashMap::from([
            (HASH_MD5.to_string(), vec![4u8; 16]),
            (HASH_SHA256.to_string(), vec![5u8; 32]),
        ]);
        let composite_hashes = HashMap::from([(HASH_SHA256.to_string(), vec![6u8; 32])]);
        let summary = MultipartObjectSummary {
            checksum_type: MultipartChecksumType::Composite,
            part_count: 3,
            composite_hashes: composite_hashes.clone(),
        };

        let etag = Some(hex::encode(&hashes[HASH_MD5]));
        let info = routed_info(&read, 42, etag.clone(), hashes.clone(), Some(summary));

        assert_eq!(info.size, 42);
        assert_eq!(info.version_created_at, Some(version_created_at));
        assert_eq!(info.etag, etag);
        assert_eq!(info.hashes, hashes);
        assert_eq!(info.checksum_type, MultipartChecksumType::Composite);
        assert_eq!(info.composite_hashes, composite_hashes);
        assert_eq!(info.part_count, Some(3));
    }

    #[test]
    fn routed_empty_preserved() {
        let read = RoutedRead {
            user_id: UserId::nil(RealmId::from_bytes([3u8; 32])),
            realm_id: RealmId::from_bytes([3u8; 32]),
            blake3: [9u8; 32],
            version_id: Some(Ulid::from(7u128)),
            metadata: HashMap::new(),
            version_created_at: Some(SystemTime::UNIX_EPOCH),
            source_policies: Vec::new(),
            restrictions: None,
        };
        let hashes = HashMap::from([(HASH_MD5.to_string(), vec![0u8; 16])]);

        let etag = Some(hex::encode(&hashes[HASH_MD5]));
        let info = routed_info(&read, 0, etag.clone(), hashes.clone(), None);

        assert_eq!(info.size, 0);
        assert_eq!(info.etag, etag);
        assert_eq!(info.hashes, hashes);
        assert_eq!(info.checksum_type, MultipartChecksumType::FullObject);
        assert_eq!(info.part_count, None);
    }

    #[tokio::test]
    async fn promotes_serving_realm() {
        // A user of another realm promotes pending content into the serving realm's hash index.
        use crate::blob::promote::tests::received::{fixture, pending};
        use aruna_core::events::BlobEvent;
        use aruna_core::keyspaces::PATHS_INDEX_KEYSPACE;
        use aruna_core::structs::execution::job::input::RoCrateLimits;
        use aruna_core::structs::storage::blob::{ArchiveKey, HashIndex};

        let (_temp, context, plan, _) = fixture().await;
        let (serving, group_id) = (RealmId([1; 32]), Ulid::from_bytes([8; 16]));
        let foreign = UserId::local(Ulid::generate(), RealmId([9; 32]));
        let data = b"foreign content".to_vec();
        let hash = *blake3::hash(&data).as_bytes();
        let (location, version) =
            pending(&context, plan, foreign, "foreign", data, hash, false).await;
        let archive = ArchiveKey::of(&location);
        let admit = BlobEffect::AdmitRead {
            key: plan.key,
            archive: archive.clone(),
        };
        let blob = context.blob_handle.as_ref().unwrap();
        let Ok(BlobEvent::ReadAdmitted { lease }) = blob.send_blob_effect(admit).await.into_blob()
        else {
            panic!("read not admitted");
        };
        let node_id = context.net_handle.as_ref().unwrap().node_id();
        let input = GetObjectInput {
            bucket: "bucket".to_string(),
            key: "foreign".to_string(),
            version_id: None,
            range: None,
            group_id,
            user_identity: foreign,
            realm_id: serving,
            node_id,
        };
        let limits = RoCrateLimits::default();
        let origin = (input.realm_id, input.node_id);
        drive(
            PromoteLeasedOperation::new(origin, archive, lease, &limits),
            &context,
        )
        .await
        .unwrap();

        for (realm_id, indexed) in [(serving, true), (foreign.realm_id, false)] {
            let alias = HashIndex::new(
                hash,
                version.version_id,
                realm_id,
                group_id,
                node_id,
                "bucket".to_string(),
                "foreign".to_string(),
            );
            let read = StorageEffect::Read {
                key_space: PATHS_INDEX_KEYSPACE,
                key: alias.to_bytes().unwrap().into(),
                txn_id: None,
            };
            let event = context.storage_handle.send_storage_effect(read).await;
            let Event::Storage(StorageEvent::ReadResult { value, .. }) = event else {
                panic!("index read failed: {event:?}");
            };
            assert_eq!(value.is_some(), indexed);
        }
    }

    #[test]
    fn remote_lock_typed() {
        let mut failures = HolderFailures::default();
        failures.record(BaoReadError::Refused(BaoReadRefusal::NotFound));
        failures.record(BaoReadError::Refused(BaoReadRefusal::BucketLocked(
            bucket_id(),
        )));
        assert_eq!(
            failures.into_error(),
            GetObjectError::ConversionError(ConversionError::BucketKey(BucketKeyError::Locked(
                bucket_id()
            )))
        );
    }

    #[test]
    fn ranged_holder_read() {
        let base = input();
        let holder = iroh::SecretKey::from_bytes(&[9; 32]).public();
        let range = ObjectRangeRequest::StartEnd { start: 10, end: 19 };
        let routed = RoutedRead {
            user_id: base.user_identity,
            realm_id: base.realm_id,
            blake3: [7u8; 32],
            version_id: None,
            metadata: HashMap::new(),
            version_created_at: None,
            source_policies: Vec::new(),
            restrictions: None,
        };
        let mut op = HolderReadOperation::new(routed, false, Some(range.clone()));
        assert!(op.first().is_ok());
        let local = Event::Net(NetEvent::LocalNode(Some(base.node_id)));
        assert!(op.next(IoResult::Event(Box::new(local))).is_ok());
        let holders: Result<Vec<NodeId>, GetHoldersError> = Ok(vec![holder]);
        let probe = op.next(IoResult::Child(ChildOutcome::new(holders)));
        let mut request = BaoReadRequest {
            auth_context: AuthContext {
                user_id: base.user_identity,
                realm_id: base.realm_id,
                path_restrictions: None,
                session: None,
            },
            realm_id: base.realm_id,
            target: BaoReadTarget::Blake3([7u8; 32]),
            expected_blake3: Some([7u8; 32]),
            metadata_only: true,
            destination: None,
            known_refs: Vec::new(),
            range: None,
            disallow_encrypted: false,
        };
        assert_eq!(
            probe,
            Ok(Next::Call(IoCall::child(ManagedReadOperation::new(
                holder,
                request.clone(),
            ))))
        );
        let meta: Result<BaoReadOutput, BaoReadError> = Ok(BaoReadOutput::Metadata {
            size: 100,
            blake3: [7u8; 32],
            etag: None,
            hashes: HashMap::new(),
            policies: Vec::new(),
        });
        let ranged = op.next(IoResult::Child(ChildOutcome::new(meta)));
        request.metadata_only = false;
        request.range = Some(10..20);
        assert_eq!(
            ranged,
            Ok(Next::Call(IoCall::child(ManagedReadOperation::new(
                holder, request,
            ))))
        );
        let chunk = Bytes::from_static(b"0123456789");
        let streamed: Result<BaoReadOutput, BaoReadError> = Ok(BaoReadOutput::Stream {
            blob: BackendStream::new(stream::iter(vec![Ok::<Bytes, std::io::Error>(chunk)])),
            size: 10,
            blake3: [7u8; 32],
            etag: None,
            hashes: HashMap::new(),
            policies: Vec::new(),
            encrypted: false,
        });
        let Ok(Next::Done(HolderRead::Blob(result))) =
            op.next(IoResult::Child(ChildOutcome::new(streamed)))
        else {
            panic!("expected routed blob");
        };
        assert_eq!(result.info.size, 100);
        assert_eq!(result.resolved_range, Some(range.resolve(100).unwrap()));
    }
}
