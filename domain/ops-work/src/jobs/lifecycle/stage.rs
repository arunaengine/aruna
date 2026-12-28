//! Stages one stored input version on a target by reading it from a legal holder in turn.
//! The bytes are checked against the stored hash before the policy-gated workspace write.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use aruna_core::calls::{IoCall, IoError, IoResult, Next};
use aruna_core::id::NodeId;
use aruna_core::operation::Operation;
use aruna_core::stream::BackendStream;
use aruna_core::structs::execution::job::input::{
    InputSelection, InputSource, JobPayload, WORKFLOW_UNPROTECTED_TAG,
};
use aruna_core::structs::execution::job::local::{JobError, JobRecord};
use aruna_core::structs::identity::auth::{AuthContext, SessionRef};
use aruna_core::structs::storage::replication::VersionedObjectArn;
use tracing::{debug, warn};
use ulid::Ulid;

use crate::jobs::records::pages::ServingNode;
use crate::jobs::workflow::workspace::LOCKED_INPUT;
use aruna_core::replication_protocol::{BaoReadRefusal, BaoReadRequest, BaoReadTarget};
use aruna_ops_data::blob::holders::{GetHoldersError, GetHoldersOperation};
use aruna_ops_data::replication::bao_read::{BaoReadError, BaoReadOutput};
use aruna_ops_data::replication::managed_read::ManagedReadOperation;

/// The staged bytes of one input plus the size the caller writes with.
#[derive(Debug, PartialEq)]
pub struct StagedInput {
    pub blob: BackendStream<Result<bytes::Bytes, aruna_core::stream::StreamError>>,
    pub size: u64,
}

/// A staging failure; the job decides from it whether to retry, park or fail.
#[derive(Debug, PartialEq)]
pub struct StageError(pub JobError);

impl From<IoError> for StageError {
    fn from(error: IoError) -> Self {
        Self(JobError::retryable(format!(
            "input staging failed: {error}"
        )))
    }
}

/// Reads one exact input version from a legal holder. Holders are tried in canonical order and
/// a missing or corrupt source moves to the next one without ever changing the stored input.
#[derive(Debug, PartialEq)]
pub struct StageInputOperation {
    created_by: aruna_core::user::id::UserId,
    /// The session the job's spec captured, which the holder's policies see as at admission.
    session: Option<SessionRef>,
    source_node: Option<NodeId>,
    /// The endpoint owning the bucket, key and version identity of this input.
    ingress: Option<NodeId>,
    bucket: String,
    key: String,
    version: Ulid,
    blake3: [u8; 32],
    serving: ServingNode,
    disallow_encrypted: bool,
    /// The owning node admitted the input without a grant, so no other node is asked.
    owner_only: bool,
    /// Holders still to try, the next one last.
    holders: Vec<NodeId>,
    /// Reads of the current holder still to try, the next one last.
    targets: Vec<BaoReadTarget>,
    holder: Option<NodeId>,
    last: Option<BaoReadError>,
}

type StageNext = Result<Next<StagedInput>, StageError>;

impl StageInputOperation {
    pub fn new(
        record: &JobRecord,
        input: &InputSelection,
        version: Ulid,
        blake3: [u8; 32],
        serving: ServingNode,
    ) -> Self {
        // An inline input is refused before staging, so it names no object here.
        let (bucket, key) = match &input.source {
            InputSource::S3 { bucket, key, .. } => (bucket.as_str(), key.as_str()),
            InputSource::Inline { .. } => ("", ""),
        };
        // Only ingress owns the bucket/key/version identity; any other holder has a
        // registered copy, asked by content hash when the version is not its own.
        let captured = record
            .captured_inputs
            .iter()
            .find(|captured| captured.destination_key == input.dest_key);
        let ingress = captured.map(|captured| captured.source_node_id);
        let owner_only = captured.is_some_and(|captured| captured.grant.is_none());
        let disallow_encrypted = match &record.payload {
            JobPayload::Execution(spec) => spec.tags.contains_key(WORKFLOW_UNPROTECTED_TAG),
            _ => false,
        };
        Self {
            created_by: record.created_by,
            session: record.session.clone(),
            source_node: ingress.filter(|_| owner_only).or(input.source_node_id),
            ingress,
            bucket: bucket.to_string(),
            key: key.to_string(),
            version,
            blake3,
            serving,
            disallow_encrypted,
            owner_only,
            holders: Vec::new(),
            targets: Vec::new(),
            holder: None,
            last: None,
        }
    }

    fn holders_found(&mut self, mut holders: Vec<NodeId>) -> StageNext {
        if let Some(source) = self.source_node {
            holders.push(source);
            holders.sort_unstable_by(|left, right| left.as_bytes().cmp(right.as_bytes()));
            holders.dedup();
        }
        if holders.is_empty() {
            let (bucket, key) = (&self.bucket, &self.key);
            return Err(StageError(JobError::retryable(format!(
                "no known holder for input {bucket}/{key}"
            ))));
        }
        holders.reverse();
        self.holders = holders;
        self.next_read()
    }

    fn next_read(&mut self) -> StageNext {
        let (_, realm_id) = self.serving.ok_or_else(no_network)?;
        loop {
            if let (Some(holder), Some(target)) = (self.holder, self.targets.pop()) {
                let request = BaoReadRequest {
                    auth_context: AuthContext {
                        user_id: self.created_by,
                        realm_id,
                        path_restrictions: None,
                        session: self.session.clone(),
                    },
                    realm_id,
                    target,
                    expected_blake3: Some(self.blake3),
                    metadata_only: false,
                    // The managed read fills in this node's own destination subject, so the
                    // source evaluates placement against where the bytes would land.
                    destination: None,
                    known_refs: Vec::new(),
                    range: None,
                    disallow_encrypted: self.disallow_encrypted,
                };
                let read = ManagedReadOperation::new(holder, request);
                return Ok(Next::Call(IoCall::child(read)));
            }
            let Some(holder) = self.holders.pop() else {
                let last = self.last.take();
                return Err(StageError(stage_error(&self.bucket, &self.key, last)));
            };
            let source = VersionedObjectArn {
                realm_id,
                node_id: holder,
                bucket: self.bucket.clone(),
                key: self.key.clone(),
                version: self.version,
            };
            let is_ingress = Some(holder) == self.ingress;
            self.targets = read_targets(source, is_ingress, self.blake3);
            self.targets.reverse();
            self.holder = Some(holder);
        }
    }
}

fn no_network() -> StageError {
    StageError(JobError::retryable("remote staging needs a net handle"))
}

impl Operation for StageInputOperation {
    type Output = StagedInput;
    type Error = StageError;

    fn first(&mut self) -> StageNext {
        let (local, realm_id) = self.serving.ok_or_else(no_network)?;
        if self.owner_only {
            return self.holders_found(Vec::new());
        }
        let holders = GetHoldersOperation::new(self.blake3, realm_id, local);
        Ok(Next::Call(IoCall::child(holders)))
    }

    fn next(&mut self, result: IoResult) -> StageNext {
        let Some(holder) = self.holder else {
            let holders = result
                .child::<Vec<NodeId>, GetHoldersError>()?
                .map_err(|error| {
                    StageError(JobError::retryable(format!(
                        "input holder lookup failed: {error}"
                    )))
                })?;
            return self.holders_found(holders);
        };
        match result.child::<BaoReadOutput, BaoReadError>()? {
            Ok(BaoReadOutput::Stream { blob, size, .. }) => {
                debug!(peer = %holder, "Input staged from a remote holder");
                Ok(Next::Done(StagedInput { blob, size }))
            }
            Ok(BaoReadOutput::Metadata { .. } | BaoReadOutput::Authorized) => self.next_read(),
            Err(BaoReadError::Refused(BaoReadRefusal::ReadDenied)) if self.owner_only => {
                Err(StageError(JobError::permanent(format!(
                    "node {holder}, which keeps the input {}/{}, does not give it any more",
                    self.bucket, self.key
                ))))
            }
            Err(error) => {
                warn!(peer = %holder, error = %error, "Remote input read failed");
                self.last = Some(error);
                self.next_read()
            }
        }
    }
}

/// What one holder is asked for: its own stored version, and, when it is not
/// the endpoint that owns that object identity, the same bytes by content hash.
pub(crate) fn read_targets(
    source: VersionedObjectArn,
    is_ingress: bool,
    blake3: [u8; 32],
) -> Vec<BaoReadTarget> {
    let mut targets = vec![BaoReadTarget::ExactVersion(source)];
    if !is_ingress {
        targets.push(BaoReadTarget::Blake3(blake3));
    }
    targets
}

/// A denied or policy-blocked read fails this attempt permanently; anything
/// else may still succeed from another holder later.
pub(crate) fn stage_error(bucket: &str, key: &str, error: Option<BaoReadError>) -> JobError {
    let message = match &error {
        Some(BaoReadError::Blob(error)) => format!(
            "staging {bucket}/{key}: a node that keeps it does not answer, try again later: {error}"
        ),
        Some(error) => format!("staging {bucket}/{key} failed: {error}"),
        None => format!("staging {bucket}/{key} found no usable holder"),
    };
    match error {
        Some(BaoReadError::PolicyRequired { .. }) | Some(BaoReadError::NoDestination) => {
            JobError::permanent(message)
        }
        // The holder's key is locked: the job parks on it instead of spending an attempt.
        Some(BaoReadError::Refused(BaoReadRefusal::BucketLocked(_))) => {
            JobError::locked(format!("{LOCKED_INPUT}: {message}"))
        }
        _ => JobError::retryable(message),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tests::records::{REALM, captured_input, node, payload, user};
    use aruna_core::calls::ChildOutcome;
    use aruna_core::structs::execution::job::identity::JobId;
    use aruna_core::structs::execution::job::input::JobPayload;
    use aruna_core::structs::execution::job::local::JobErrorKind;
    use futures_util::stream;

    fn child<T, E>(result: Result<T, E>) -> IoResult
    where
        T: Send + std::fmt::Debug + PartialEq + 'static,
        E: Send + std::fmt::Debug + PartialEq + 'static,
    {
        IoResult::Child(ChildOutcome::new(result))
    }

    fn input() -> InputSelection {
        InputSelection {
            source: InputSource::S3 {
                bucket: "bucket".to_string(),
                key: "key".to_string(),
                version_id: None,
            },
            source_node_id: Some(node(5)),
            dest_key: "input".to_string(),
            mode: aruna_core::structs::execution::job::input::InputMode::Snapshot,
            container_path: None,
            name: None,
            description: None,
        }
    }

    fn stage(serving: ServingNode) -> StageInputOperation {
        let record = JobRecord::new(
            JobId::from_bytes([1u8; 16]),
            JobPayload::Execution(payload()),
            user(),
            node(1),
            1,
            1,
            None,
        );
        StageInputOperation::new(&record, &input(), Ulid::nil(), [2u8; 32], serving)
    }

    fn holders(nodes: Vec<NodeId>) -> IoResult {
        child(Ok::<_, GetHoldersError>(nodes))
    }

    fn missing() -> IoResult {
        child(Err::<BaoReadOutput, _>(BaoReadError::NoDestination))
    }

    // Staging needs a network to find holders at all.
    #[test]
    fn network_required() {
        assert!(stage(None).first().is_err());
        let mut staged = stage(Some((node(1), REALM)));
        assert!(matches!(staged.first(), Ok(Next::Call(IoCall::Child(_)))));
    }

    // A holder that is not the ingress is asked for the version, then by content hash.
    #[test]
    fn holder_reads_both() {
        let mut staged = stage(Some((node(1), REALM)));
        staged.source_node = None;
        let found = staged.next(holders(vec![node(7)]));
        assert!(matches!(found, Ok(Next::Call(IoCall::Child(_)))));
        assert_eq!(staged.targets.len(), 1);
        assert!(matches!(
            staged.next(missing()),
            Ok(Next::Call(IoCall::Child(_)))
        ));
        assert!(staged.targets.is_empty());
    }

    // The bytes of the first answering holder are the result.
    #[test]
    fn stream_ends_staging() {
        let mut staged = stage(Some((node(1), REALM)));
        staged.holder = Some(node(7));
        let answer = child(Ok::<_, BaoReadError>(BaoReadOutput::Stream {
            blob: BackendStream(Box::pin(stream::empty())),
            size: 4,
            blake3: [2u8; 32],
            etag: None,
            hashes: Default::default(),
            policies: Vec::new(),
            encrypted: false,
        }));
        assert!(matches!(
            staged.next(answer),
            Ok(Next::Done(StagedInput { size: 4, .. }))
        ));
    }

    // Without a grant only the owning node is asked, for the exact version, whatever the plan names.
    // Its refusal ends the attempt for good, and a node that is away may answer the next one.
    #[test]
    fn owner_decides_alone() {
        let staging = || {
            let mut record = JobRecord::new(
                JobId::from_bytes([1u8; 16]),
                JobPayload::Execution(payload()),
                user(),
                node(1),
                1,
                1,
                None,
            );
            record.captured_inputs = vec![captured_input(&input(), node(7))];
            let serving = Some((node(1), REALM));
            let mut staged =
                StageInputOperation::new(&record, &input(), Ulid::nil(), [2u8; 32], serving);
            assert!(matches!(staged.first(), Ok(Next::Call(IoCall::Child(_)))));
            assert_eq!(staged.holder, Some(node(7)));
            assert!(staged.holders.is_empty() && staged.targets.is_empty());
            staged
        };
        let denied = BaoReadError::Refused(BaoReadRefusal::ReadDenied);
        for (error, permanent) in [(denied, true), (BaoReadError::NotFinished, false)] {
            let answer = child(Err::<BaoReadOutput, _>(error));
            let Err(StageError(error)) = staging().next(answer) else {
                panic!("no other node is asked");
            };
            assert_eq!(
                error.kind == JobErrorKind::Permanent,
                permanent,
                "{error:?}"
            );
        }
    }

    // With every holder tried, the last failure decides how the attempt ends.
    #[test]
    fn exhausted_holders_fail() {
        let mut staged = stage(Some((node(1), REALM)));
        staged.holder = Some(node(7));
        let Err(StageError(error)) = staged.next(missing()) else {
            panic!("expected the staging error");
        };
        let expected = stage_error(
            &staged.bucket,
            &staged.key,
            Some(BaoReadError::NoDestination),
        );
        assert_eq!(error, expected);
    }

    // Unprotected workflow child jobs propagate `disallow_encrypted` into remote Bao staging.
    #[test]
    fn propagates_unprotected_tag() {
        let mut spec = payload();
        spec.tags
            .insert(WORKFLOW_UNPROTECTED_TAG.to_owned(), "1".to_owned());
        let record = JobRecord::new(
            JobId::from_bytes([2u8; 16]),
            JobPayload::Execution(spec),
            user(),
            node(1),
            1,
            1,
            None,
        );
        let staged = StageInputOperation::new(
            &record,
            &input(),
            Ulid::nil(),
            [2u8; 32],
            Some((node(1), REALM)),
        );
        assert!(staged.disallow_encrypted);
    }
}
