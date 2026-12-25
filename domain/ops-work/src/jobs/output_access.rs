//! Checks one bucket a run writes: recorded on this node in the execution group, and writable by
//! the submitter under role permissions and request policies.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use aruna_core::bucket_read::{GetBucketError, GetBucketOperation};
use aruna_core::calls::{IoCall, IoError, IoResult, Next};
use aruna_core::id::NodeId;
use aruna_core::job_request::SubmitJobError;
use aruna_core::operation::Operation;
use aruna_core::request_policy::PolicyRequestExtras;
use aruna_core::structs::identity::auth::{AuthContext, Permission};
use aruna_core::structs::storage::blob::{
    BucketInfo, bucket_permission_path, object_permission_path,
};
use aruna_core::types::GroupId;
use aruna_ops_identity::auth::error::{AuthorizeError, PolicyEnforcementError};
use aruna_ops_identity::auth::request_authorization::AuthorizeOperation;
use thiserror::Error;

/// The request operations a run is submitted under: the REST routes and the MCP tools that
/// start a run.
const SUBMIT_OPERATIONS: [&str; 4] = [
    "rest",
    "mcp:submit_job",
    "mcp:run_script",
    "mcp:start_session",
];

/// Who writes a run's outputs: its submitter, with the request context its transport saw.
#[derive(Clone, Debug, PartialEq)]
pub struct OutputWriter {
    pub auth: AuthContext,
    pub extras: PolicyRequestExtras,
}

impl OutputWriter {
    /// The submitter of a request that carried no context of its own.
    pub fn submitter(auth: AuthContext) -> Self {
        Self {
            auth,
            extras: PolicyRequestExtras::rest(),
        }
    }

    /// The submitter of a forwarded run, judged as the operation its caller used. A name no run
    /// is submitted under answers `None`, so it never reaches a policy.
    pub fn forwarded(auth: AuthContext, operation: &str) -> Option<Self> {
        SUBMIT_OPERATIONS.contains(&operation).then(|| Self {
            auth,
            extras: PolicyRequestExtras::operation(operation),
        })
    }

    /// The operation name of the assistant tool that submits the run, if one does.
    pub(crate) fn tool(&self) -> Option<String> {
        let operation = &self.extras.operation;
        (operation.starts_with("mcp:")).then(|| operation.clone())
    }
}

/// Why a run may not write one bucket. The bucket refusals and `Denied` are verdicts; the
/// other variants decide nothing.
#[derive(Debug, Error, PartialEq)]
pub enum OutputAccessError {
    /// Absent on this node, or of another group: the caller may not tell the two apart.
    #[error("s3://{0}: output bucket not found")]
    NotFound(String),
    /// Role permissions or a request policy refuse the write.
    #[error("{path}: output write denied")]
    Denied {
        bucket: String,
        path: String,
        #[source]
        source: AuthorizeError,
    },
    #[error("s3://{bucket}: {source}")]
    Lookup {
        bucket: String,
        #[source]
        source: GetBucketError,
    },
    #[error("{path}: output write check failed: {source}")]
    Check {
        path: String,
        #[source]
        source: AuthorizeError,
    },
    #[error(transparent)]
    Io(#[from] IoError),
}

/// Reads the bucket record, then authorizes WRITE on the bucket, or on one object of it, as the
/// writer; for a path-restricted writer the bucket need only be free of denials. Without a writer
/// only the record is checked. Answers the bucket.
#[derive(Debug, PartialEq)]
pub struct OutputAccessOperation {
    writer: Option<OutputWriter>,
    group_id: GroupId,
    node_id: NodeId,
    bucket: String,
    key: Option<String>,
    /// The bucket record, held while its write is authorized.
    info: Option<BucketInfo>,
}

type AccessNext = Result<Next<BucketInfo>, OutputAccessError>;

impl Operation for OutputAccessOperation {
    type Output = BucketInfo;
    type Error = OutputAccessError;

    fn first(&mut self) -> AccessNext {
        let read = GetBucketOperation::new(self.bucket.clone());
        Ok(Next::Call(IoCall::child(read)))
    }

    fn next(&mut self, result: IoResult) -> AccessNext {
        match self.info.take() {
            None => self.bucket_read(result),
            Some(info) => self.write_checked(info, result),
        }
    }

    fn expected_error(error: &OutputAccessError) -> bool {
        matches!(
            error,
            OutputAccessError::NotFound(_) | OutputAccessError::Denied { .. }
        )
    }
}

impl OutputAccessOperation {
    /// The check of `bucket` on `node_id` for a run of `group_id`.
    pub fn new(
        writer: Option<OutputWriter>,
        (group_id, node_id): (GroupId, NodeId),
        bucket: &str,
    ) -> Self {
        Self {
            writer,
            group_id,
            node_id,
            bucket: bucket.to_string(),
            key: None,
            info: None,
        }
    }

    /// The same check on the one object `key` the run writes.
    pub fn with_key(mut self, key: &str) -> Self {
        self.key = Some(key.to_string());
        self
    }

    fn bucket_read(&mut self, result: IoResult) -> AccessNext {
        let bucket = self.bucket.clone();
        let info = match result.child::<BucketInfo, GetBucketError>()? {
            Ok(info) => info,
            Err(GetBucketError::NotFound) => return Err(OutputAccessError::NotFound(bucket)),
            Err(source) => return Err(OutputAccessError::Lookup { bucket, source }),
        };
        if info.group_id != self.group_id {
            return Err(OutputAccessError::NotFound(bucket));
        }
        let Some(writer) = self.writer.as_ref() else {
            return Ok(Next::Done(info));
        };
        let auth = &writer.auth;
        let (path, extras) = (self.path(auth), writer.extras.clone());
        let (realm, write) = (auth.realm_id, &Permission::WRITE);
        // A path-restricted writer may hold WRITE on folders only, so its objects are checked
        // where they are named; a role DENY or a policy on the bucket still refuses it here.
        let check = match self.key.is_none() && auth.path_restrictions.is_some() {
            true => AuthorizeOperation::unless_denied(realm, auth, &path, write, extras),
            false => AuthorizeOperation::new(realm, auth, &path, write, extras),
        };
        self.info = Some(info);
        Ok(Next::Call(IoCall::child(check)))
    }

    fn write_checked(&mut self, info: BucketInfo, result: IoResult) -> AccessNext {
        let refused = match result.child::<(), AuthorizeError>()? {
            Ok(()) => return Ok(Next::Done(info)),
            Err(refused) => refused,
        };
        let path = match self.writer.as_ref() {
            Some(writer) => self.path(&writer.auth),
            None => self.bucket.clone(),
        };
        Err(match refused {
            source @ (AuthorizeError::PermissionDenied
            | AuthorizeError::Policy(PolicyEnforcementError::Denied { .. })) => {
                OutputAccessError::Denied {
                    bucket: self.bucket.clone(),
                    path,
                    source,
                }
            }
            source => OutputAccessError::Check { path, source },
        })
    }

    fn path(&self, auth: &AuthContext) -> String {
        let (realm, group, node) = (auth.realm_id, self.group_id, self.node_id);
        match &self.key {
            Some(key) => object_permission_path(realm, group, node, &self.bucket, key),
            None => bucket_permission_path(realm, group, node, &self.bucket),
        }
    }
}

/// A missing or foreign bucket is the submitter's error; a denied write refuses the submitter;
/// a lookup or check that decided nothing, an unreadable bucket record too, is retryable.
impl From<OutputAccessError> for SubmitJobError {
    fn from(error: OutputAccessError) -> Self {
        let message = error.to_string();
        match error {
            OutputAccessError::NotFound(_) => Self::InvalidWorkspace(message),
            OutputAccessError::Denied { bucket, .. } => {
                Self::OutputDenied(format!("s3://{bucket}"))
            }
            OutputAccessError::Lookup { .. } | OutputAccessError::Check { .. } => {
                Self::PlacementUnavailable(message)
            }
            OutputAccessError::Io(error) => Self::from(error),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tests::records::{REALM, node, user};
    use aruna_core::calls::ChildOutcome;
    use aruna_core::errors::StorageError;
    use aruna_core::structs::identity::auth::PathRestriction;
    use aruna_core::structs::storage::format::Compression;
    use ulid::Ulid;

    fn group() -> GroupId {
        Ulid::from_bytes([2u8; 16])
    }

    fn writer() -> OutputWriter {
        OutputWriter::submitter(AuthContext::new(user(), REALM))
    }

    fn restricted() -> OutputWriter {
        let mut writer = writer();
        writer.auth.path_restrictions = Some(vec![PathRestriction {
            pattern: "/realm/g/group/data/**".to_string(),
            permission: Permission::WRITE,
        }]);
        writer
    }

    fn info(group_id: GroupId) -> BucketInfo {
        BucketInfo {
            group_id,
            created_at: std::time::SystemTime::UNIX_EPOCH,
            created_by: user(),
            cors_configuration: None,
            storage_routing: Vec::new(),
            placement_policies: Vec::new(),
            placement_policy_generation: 0,
            compression: Compression::Off,
            distribution: None,
        }
    }

    fn bucket(result: Result<BucketInfo, GetBucketError>) -> IoResult {
        IoResult::Child(ChildOutcome::new(result))
    }

    fn verdict(result: Result<(), AuthorizeError>) -> IoResult {
        IoResult::Child(ChildOutcome::new(result))
    }

    fn check(writer: Option<OutputWriter>) -> OutputAccessOperation {
        OutputAccessOperation::new(writer, (group(), node(1)), "dest")
    }

    fn authorize(writer: &OutputWriter, path: &str) -> AccessNext {
        let auth = &writer.auth;
        let extras = writer.extras.clone();
        let check = AuthorizeOperation::new(REALM, auth, path, &Permission::WRITE, extras);
        Ok(Next::Call(IoCall::child(check)))
    }

    /// The check after its bucket answered in the execution group.
    fn authorizing(writer: OutputWriter) -> OutputAccessOperation {
        let mut operation = check(Some(writer));
        operation.first().expect("bucket read");
        operation
            .next(bucket(Ok(info(group()))))
            .expect("write check");
        operation
    }

    // The bucket is read first, then WRITE on its path is authorized as the writer, with its context.
    #[test]
    fn authorizes_bucket_write() {
        let mut operation = check(Some(writer()));
        let read = GetBucketOperation::new("dest".to_string());
        assert_eq!(operation.first(), Ok(Next::Call(IoCall::child(read))));
        let path = bucket_permission_path(REALM, group(), node(1), "dest");
        assert_eq!(
            operation.next(bucket(Ok(info(group())))),
            authorize(&writer(), &path)
        );
        assert_eq!(
            operation.next(verdict(Ok(()))),
            Ok(Next::Done(info(group())))
        );
    }

    // A DENY grant and a refusing request policy are both a denial; the submit refuses the caller.
    #[test]
    fn denial_refuses_writer() {
        let policy = PolicyEnforcementError::Denied {
            name: "no-dest-writes".to_string(),
            reason: "denied".to_string(),
        };
        let path = bucket_permission_path(REALM, group(), node(1), "dest");
        for refusal in [
            AuthorizeError::PermissionDenied,
            AuthorizeError::Policy(policy),
        ] {
            let answer = authorizing(writer()).next(verdict(Err(refusal)));
            let Err(error) = answer else {
                panic!("the write is refused: {answer:?}");
            };
            assert!(
                matches!(&error, OutputAccessError::Denied { path: refused, .. } if *refused == path)
            );
            let denied = SubmitJobError::from(error);
            assert_eq!(
                denied,
                SubmitJobError::OutputDenied("s3://dest".to_string())
            );
            assert_eq!(denied.to_string(), "s3://dest: output write denied");
        }
    }

    // A bucket this node does not record and one of another group are the submitter's error, and
    // the submitter gets the same answer for both.
    #[test]
    fn refuses_unknown_bucket() {
        let missing = check(Some(writer())).next(bucket(Err(GetBucketError::NotFound)));
        let foreign = check(Some(writer())).next(bucket(Ok(info(Ulid::from_bytes([9u8; 16])))));
        let not_found = OutputAccessError::NotFound("dest".to_string());
        assert_eq!(missing, Err(not_found));
        assert_eq!(foreign, missing);
        let missing = SubmitJobError::from(missing.expect_err("refused"));
        let foreign = SubmitJobError::from(foreign.expect_err("refused"));
        let text = "s3://dest: output bucket not found".to_string();
        assert_eq!(missing, SubmitJobError::InvalidWorkspace(text));
        assert_eq!(foreign.to_string(), missing.to_string());
        assert_eq!(foreign, missing);
    }

    // A lookup or a check that failed without a verdict is retryable, never a refusal, also when
    // the bucket record cannot be decoded.
    #[test]
    fn faults_stay_retryable() {
        use aruna_core::errors::ConversionError;

        let lookup = check(Some(writer())).next(bucket(Err(GetBucketError::Incomplete)));
        let unreadable = ConversionError::PostcardError(postcard::Error::DeserializeUnexpectedEnd);
        let decode = check(Some(writer())).next(bucket(Err(unreadable.into())));
        let policy = PolicyEnforcementError::Unavailable("unread".to_string());
        let unread = authorizing(writer()).next(verdict(Err(AuthorizeError::Policy(policy))));
        let storage = AuthorizeError::Storage(StorageError::Timeout);
        let failed = authorizing(writer()).next(verdict(Err(storage)));
        assert!(
            matches!(unread, Err(OutputAccessError::Check { .. })),
            "{unread:?}"
        );
        for fault in [lookup, decode, unread, failed] {
            let error = SubmitJobError::from(fault.expect_err("no verdict"));
            assert!(
                matches!(error, SubmitJobError::PlacementUnavailable(_)),
                "{error:?}"
            );
        }
    }

    // A restricted writer's bucket is checked for denials only, with its context, and a denial
    // refuses it as it refuses the unrestricted writer; an object is authorized on its own path.
    #[test]
    fn restricted_writer_objects() {
        let mut whole = check(Some(restricted()));
        whole.first().expect("bucket read");
        let path = bucket_permission_path(REALM, group(), node(1), "dest");
        let narrowed = restricted();
        let (auth, write) = (&narrowed.auth, &Permission::WRITE);
        let denials = AuthorizeOperation::unless_denied(REALM, auth, &path, write, narrowed.extras);
        assert_eq!(
            whole.next(bucket(Ok(info(group())))),
            Ok(Next::Call(IoCall::child(denials)))
        );
        let denied = whole.next(verdict(Err(AuthorizeError::PermissionDenied)));
        let refusal = SubmitJobError::OutputDenied("s3://dest".to_string());
        assert_eq!(SubmitJobError::from(denied.expect_err("denied")), refusal);

        let mut object = check(Some(restricted())).with_key("out/a.txt");
        object.first().expect("bucket read");
        let path = object_permission_path(REALM, group(), node(1), "dest", "out/a.txt");
        assert_eq!(
            object.next(bucket(Ok(info(group())))),
            authorize(&restricted(), &path)
        );
    }

    // The writer's session reaches the request policies: a policy that requires a portal session
    // admits the writer that carries one and refuses the same caller without it.
    #[tokio::test]
    async fn session_reaches_policies() {
        use aruna_core::request_policy::{PolicyKind, RequestPolicy};
        use aruna_core::structs::identity::auth::{SessionKind, SessionRef};
        use aruna_runner::testing::{seed_bucket, seed_open_access, test_context};
        use aruna_storage::storage::memory::MemoryStorage;

        let context = test_context(MemoryStorage::open());
        let policy = RequestPolicy {
            policy_id: Ulid::from_parts(3, 3),
            name: "portal-writes".to_string(),
            kind: PolicyKind::Require,
            when: None,
            expression: "request.session.kind == 'portal'".to_string(),
            enabled: true,
        };
        let scope = (REALM, group(), node(1));
        let owner = seed_open_access(&context, scope, "none/**", None, vec![policy]).await;
        seed_bucket(&context, "dest", group(), owner.user_id, Vec::new()).await;
        let mut portal = owner.clone();
        portal.session = Some(SessionRef {
            sid: "portal-session".to_string(),
            kind: SessionKind::Portal,
            name: None,
            via: None,
        });
        let checked = |auth: AuthContext| {
            let writer = Some(OutputWriter::submitter(auth));
            let check = OutputAccessOperation::new(writer, (group(), node(1)), "dest");
            aruna_runner::driver::drive(check, &context)
        };
        let admitted = checked(portal).await.expect("admitted");
        assert_eq!(admitted.group_id, group());
        let refused = checked(owner).await.expect_err("refused");
        let denied = SubmitJobError::OutputDenied("s3://dest".to_string());
        assert_eq!(SubmitJobError::from(refused), denied);
    }

    // A forwarded run is judged as its caller's operation: a policy that refuses that operation
    // stops an MCP caller's write and one that refuses `rest` does not; a REST caller stays `rest`.
    #[tokio::test]
    async fn forwarded_operation_judged() {
        use aruna_core::request_policy::{PolicyKind, RequestPolicy};
        use aruna_runner::testing::{seed_bucket, seed_open_access, test_context};
        use aruna_storage::storage::memory::MemoryStorage;

        for (refused, allowed) in [("mcp:submit_job", false), ("rest", true)] {
            let context = test_context(MemoryStorage::open());
            let policy = RequestPolicy {
                policy_id: Ulid::from_parts(3, 3),
                name: "operation-writes".to_string(),
                kind: PolicyKind::Deny,
                when: None,
                expression: format!("operation == '{refused}'"),
                enabled: true,
            };
            let scope = (REALM, group(), node(1));
            let owner = seed_open_access(&context, scope, "none/**", None, vec![policy]).await;
            seed_bucket(&context, "dest", group(), owner.user_id, Vec::new()).await;
            let writer = OutputWriter::forwarded(owner.clone(), "mcp:submit_job");
            assert!(writer.is_some(), "a tool that submits runs is known");
            let check = OutputAccessOperation::new(writer, (group(), node(1)), "dest");
            let verdict = aruna_runner::driver::drive(check, &context).await;
            assert_eq!(verdict.is_ok(), allowed, "{refused} refused: {verdict:?}");
            let rest = OutputWriter::forwarded(owner.clone(), "rest");
            assert_eq!(rest, Some(OutputWriter::submitter(owner)));
        }
        let caller = AuthContext::new(user(), REALM);
        assert_eq!(OutputWriter::forwarded(caller, "mcp:delete_bucket"), None);
    }

    // Without a writer only the record is checked; an answer of another kind is refused.
    #[test]
    fn record_only_check() {
        let mut operation = check(None);
        operation.first().expect("bucket read");
        assert_eq!(
            operation.next(bucket(Ok(info(group())))),
            Ok(Next::Done(info(group())))
        );
        let wrong = check(Some(writer())).next(verdict(Ok(())));
        assert!(matches!(wrong, Err(OutputAccessError::Io(_))), "{wrong:?}");
    }
}
