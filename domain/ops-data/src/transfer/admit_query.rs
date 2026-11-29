//! Admits one loopback request of a query worker: before its grant expires, while the caller's
//! token still holds and its account is active, and only inside the scopes the grant names.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use aruna_core::calls::{IoCall, IoError, IoResult, Next};
use aruna_core::operation::Operation;
use aruna_core::query::{GrantOwner, QueryGrant};
use aruna_core::types::GroupId;
use aruna_ops_identity::auth::bearer_token::{AccountDeactivatedOperation, GrantValidOperation};
use aruna_ops_identity::auth::error::ArunaBearerError;
use thiserror::Error;

use crate::s3::bucket::metadata::ReadIncarnationOperation;

/// Why a worker request was not admitted. Only `Unavailable` is the node's fault.
#[derive(Debug, Error, PartialEq)]
pub enum AdmitQueryError {
    #[error("the query credential has expired")]
    Expired,
    #[error("the token behind the query was revoked or cut off")]
    Revoked,
    #[error("the account is deactivated")]
    Deactivated,
    #[error("{0}")]
    Denied(&'static str),
    #[error("the bucket was recreated after the query started")]
    Recreated,
    /// A read the checks need failed; never answered as a denial.
    #[error("{what} is unavailable: {reason}")]
    Unavailable { what: &'static str, reason: String },
}

/// What one worker request asks for: a read or a write of `key` in `bucket`.
#[derive(Clone, Debug, PartialEq)]
pub struct QueryRequest {
    pub bucket: Option<String>,
    pub key: Option<String>,
    pub write: bool,
    /// Whether the S3 operation is one a result upload uses.
    pub uploads: bool,
}

#[derive(Debug, PartialEq)]
enum Step {
    Token,
    Account,
    Incarnation,
}

/// The group and incarnation of the scope a request falls in, once every check passed.
#[derive(Debug, PartialEq)]
pub struct AdmitQueryOperation {
    grant: QueryGrant,
    request: QueryRequest,
    now_ms: u64,
    step: Step,
    scope: Option<(GroupId, u128)>,
}

type Turn = Result<Next<(GroupId, u128)>, AdmitQueryError>;

impl AdmitQueryOperation {
    pub fn new(grant: QueryGrant, request: QueryRequest) -> Self {
        Self {
            grant,
            request,
            now_ms: 0,
            step: Step::Token,
            scope: None,
        }
    }

    fn account(&mut self) -> Turn {
        self.step = Step::Account;
        let check = AccountDeactivatedOperation::new(&self.grant.auth.user_id);
        Ok(Next::Call(IoCall::child(check)))
    }

    /// The scope the request falls in, then the bucket's incarnation the scope pinned.
    fn scope(&mut self) -> Turn {
        let (request, grant) = (&self.request, &self.grant);
        let key = request.key.as_deref();
        let scope = match (request.write, request.bucket.as_deref()) {
            (false, Some(bucket)) => {
                (grant.reads(bucket, key)).map(|scope| (scope.group_id, scope.incarnation))
            }
            (true, Some(bucket)) => (grant.write.as_ref())
                .filter(|_| request.uploads)
                .filter(|scope| scope.bucket == bucket && Some(scope.key.as_str()) == key)
                .map(|scope| (scope.group_id, scope.incarnation)),
            (_, None) => None,
        };
        let denied = AdmitQueryError::Denied("The query may not reach this object");
        self.scope = Some(scope.ok_or(denied)?);
        self.step = Step::Incarnation;
        let bucket = request.bucket.clone().unwrap_or_default();
        Ok(Next::Call(IoCall::child(ReadIncarnationOperation::new(
            bucket,
        ))))
    }
}

fn unavailable(what: &'static str, reason: impl ToString) -> AdmitQueryError {
    AdmitQueryError::Unavailable {
        what,
        reason: reason.to_string(),
    }
}

impl From<IoError> for AdmitQueryError {
    fn from(error: IoError) -> Self {
        unavailable("The query state", error)
    }
}

impl Operation for AdmitQueryOperation {
    type Output = (GroupId, u128);
    type Error = AdmitQueryError;

    fn stamp(&mut self, now_ms: u64) {
        self.now_ms = now_ms;
    }

    fn first(&mut self) -> Turn {
        if self.now_ms >= self.grant.expires_at_ms {
            return Err(AdmitQueryError::Expired);
        }
        match &self.grant.owner {
            // The node's own collection acts for no user, so no token or account applies.
            GrantOwner::Node if self.request.write => {
                Err(AdmitQueryError::Denied("The node's collection only reads"))
            }
            GrantOwner::Node => self.scope(),
            GrantOwner::Caller(token) => {
                let check = GrantValidOperation::new(token, &self.grant.auth.user_id);
                Ok(Next::Call(IoCall::child(check)))
            }
            // A job only reads; its token is rechecked for revocation, not for its lifetime.
            GrantOwner::Job(_) if self.request.write => {
                Err(AdmitQueryError::Denied("A job's worker only reads"))
            }
            GrantOwner::Job(token) => {
                let check = GrantValidOperation::new(token, &self.grant.auth.user_id).lasting();
                Ok(Next::Call(IoCall::child(check)))
            }
        }
    }

    fn next(&mut self, result: IoResult) -> Turn {
        let child = |error: IoError| unavailable("the query state", error);
        match self.step {
            Step::Token => match result.child::<bool, ArunaBearerError>().map_err(child)? {
                Ok(true) => self.account(),
                Ok(false) => Err(AdmitQueryError::Revoked),
                Err(error) => Err(unavailable("Revocation state", error)),
            },
            Step::Account => match result.child::<bool, ArunaBearerError>().map_err(child)? {
                Ok(false) => self.scope(),
                Ok(true) => Err(AdmitQueryError::Deactivated),
                Err(error) => Err(unavailable("Account state", error)),
            },
            Step::Incarnation => {
                let current = result.child::<u128, IoError>().map_err(child)?;
                let current = current.map_err(|error| unavailable("The bucket state", error))?;
                let (group_id, incarnation) = self
                    .scope
                    .ok_or_else(|| unavailable("The query state", "the scope was not read"))?;
                match current == incarnation {
                    true => Ok(Next::Done((group_id, incarnation))),
                    false => Err(AdmitQueryError::Recreated),
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use aruna_core::calls::ChildOutcome;
    use aruna_core::query::{ReadReach, ReadScope, ResultScope};
    use aruna_core::structs::identity::auth::AuthContext;
    use aruna_core::structs::identity::realm::RealmId;
    use aruna_core::user::id::UserId;
    use ulid::Ulid;

    use super::*;

    fn grant(owner: GrantOwner) -> QueryGrant {
        let realm = RealmId::from_bytes([1; 32]);
        QueryGrant {
            auth: AuthContext::new(UserId::local(Ulid(5), realm), realm),
            reads: vec![ReadScope {
                group_id: Ulid(3),
                bucket: "data".to_string(),
                incarnation: 9,
                reach: ReadReach::File("runs/a.csv".to_string()),
            }],
            write: None,
            expires_at_ms: 100,
            owner,
        }
    }

    fn read(key: &str) -> QueryRequest {
        QueryRequest {
            bucket: Some("data".to_string()),
            key: Some(key.to_string()),
            write: false,
            uploads: false,
        }
    }

    fn answer<T: std::fmt::Debug + PartialEq + Send + 'static>(value: T) -> IoResult {
        IoResult::Child(ChildOutcome::new(Ok::<T, IoError>(value)))
    }

    #[test]
    fn node_reads_scope() {
        // A node-owned grant skips the token checks but still pins scope and incarnation.
        let mut admit = AdmitQueryOperation::new(grant(GrantOwner::Node), read("runs/a.csv"));
        admit.stamp(1);
        assert!(matches!(admit.first(), Ok(Next::Call(_))));
        assert_eq!(admit.next(answer(9u128)), Ok(Next::Done((Ulid(3), 9))));
        let mut longer = AdmitQueryOperation::new(grant(GrantOwner::Node), read("runs/a.csv.x"));
        longer.stamp(1);
        assert!(matches!(longer.first(), Err(AdmitQueryError::Denied(_))));
    }

    /// A token that expired at second 1000, long before the reads below.
    fn token() -> aruna_core::structs::storage::backend_import::TokenGrant {
        aruna_core::structs::storage::backend_import::TokenGrant {
            token_hash: "t".to_string(),
            issuer: RealmId::from_bytes([1; 32]),
            issued_at_secs: 1,
            expires_at_secs: 1_000,
            via: None,
        }
    }

    /// The lasting check's verdict at second `now` against a realm config with `revoked`.
    fn lasting_verdict(revoked: bool, now: u64) -> bool {
        use aruna_core::structs::identity::realm::{RealmConfigDocument, TokenRevocation};
        let realm = RealmId::from_bytes([1; 32]);
        let user = UserId::local(Ulid(5), realm);
        let mut config = RealmConfigDocument::new(realm, Vec::new(), 2);
        if revoked {
            config.revoked_tokens.push(TokenRevocation {
                token_hash: "t".to_string(),
                expires_at: aruna_core::auth::token_revocation_expiry(1_000),
            });
        }
        let actor = aruna_core::structs::identity::auth::Actor {
            node_id: iroh::SecretKey::from_bytes(&[2; 32]).public(),
            user_id: user,
            realm_id: realm,
        };
        let row = IoResult::Values(vec![Some(config.to_bytes(&actor).unwrap().into())]);
        let mut check = GrantValidOperation::new(&token(), &user).lasting();
        check.stamp(now * 1000);
        check.first().unwrap();
        matches!(check.next(row), Ok(Next::Done(true)))
    }

    #[test]
    fn jobs_outlive_tokens() {
        // A job's reads recheck its token past the token's own lifetime: an expired token that
        // was never revoked still reads, a revoked one stays refused, and a job never writes.
        let mut job = AdmitQueryOperation::new(grant(GrantOwner::Job(token())), read("runs/a.csv"));
        job.stamp(50);
        let check = GrantValidOperation::new(&token(), &job.grant.auth.user_id).lasting();
        assert_eq!(job.first(), Ok(Next::Call(IoCall::child(check))));
        assert!(lasting_verdict(false, 5_000));
        assert!(!lasting_verdict(true, 5_000));
        assert_eq!(job.next(bearer(Ok(false))), Err(AdmitQueryError::Revoked));
        let mut write = read("runs/a.csv");
        write.write = true;
        let mut writing = AdmitQueryOperation::new(grant(GrantOwner::Job(token())), write);
        writing.stamp(50);
        assert!(matches!(writing.first(), Err(AdmitQueryError::Denied(_))));
    }

    fn bearer(answer: Result<bool, ArunaBearerError>) -> IoResult {
        IoResult::Child(ChildOutcome::new(answer))
    }

    /// A caller's request at its token check, before the grant expires.
    fn caller(request: QueryRequest) -> AdmitQueryOperation {
        let mut admit = AdmitQueryOperation::new(grant(GrantOwner::Caller(token())), request);
        admit.stamp(50);
        let check = GrantValidOperation::new(&token(), &admit.grant.auth.user_id);
        assert_eq!(admit.first(), Ok(Next::Call(IoCall::child(check))));
        admit
    }

    #[test]
    fn callers_stay_checked() {
        // A revoked token or a deactivated account refuses; a failed read of either is the
        // node's outage, never a refusal.
        let revoked = caller(read("runs/a.csv")).next(bearer(Ok(false)));
        assert_eq!(revoked, Err(AdmitQueryError::Revoked));
        let down = || Err(ArunaBearerError::RevocationUnavailable);
        let failed = caller(read("runs/a.csv")).next(bearer(down()));
        assert!(matches!(failed, Err(AdmitQueryError::Unavailable { .. })));
        let mut admit = caller(read("runs/a.csv"));
        let account = AccountDeactivatedOperation::new(&admit.grant.auth.user_id);
        assert_eq!(
            admit.next(bearer(Ok(true))),
            Ok(Next::Call(IoCall::child(account)))
        );
        assert_eq!(
            admit.next(bearer(Ok(true))),
            Err(AdmitQueryError::Deactivated)
        );
        let mut unread = caller(read("runs/a.csv"));
        unread.next(bearer(Ok(true))).unwrap();
        let failed = unread.next(bearer(down()));
        assert!(matches!(failed, Err(AdmitQueryError::Unavailable { .. })));
    }

    #[test]
    fn writes_need_uploads() {
        // A write is admitted only as a result upload of the exact key the grant names.
        let mut written = grant(GrantOwner::Caller(token()));
        written.write = Some(ResultScope {
            group_id: Ulid(3),
            bucket: "data".to_string(),
            incarnation: 9,
            key: "results/q.parquet".to_string(),
            query_id: Ulid(8),
            intent: None,
        });
        let write = |key: &str, uploads: bool| QueryRequest {
            write: true,
            uploads,
            ..read(key)
        };
        let admitted = |request: QueryRequest| {
            let mut admit = AdmitQueryOperation::new(written.clone(), request);
            admit.stamp(50);
            admit.first().unwrap();
            admit.next(bearer(Ok(true))).unwrap();
            admit.next(bearer(Ok(false)))
        };
        let upload = admitted(write("results/q.parquet", true));
        assert!(matches!(upload, Ok(Next::Call(_))), "{upload:?}");
        let other = admitted(write("results/other.parquet", true));
        assert!(matches!(other, Err(AdmitQueryError::Denied(_))));
        let delete = admitted(write("results/q.parquet", false));
        assert!(matches!(delete, Err(AdmitQueryError::Denied(_))));
    }

    #[test]
    fn outages_stay_unavailable() {
        // A failed incarnation read is the node's outage, never a denial of the caller.
        let mut admit = AdmitQueryOperation::new(grant(GrantOwner::Node), read("runs/a.csv"));
        admit.stamp(1);
        admit.first().unwrap();
        let failed = IoResult::Child(ChildOutcome::new(Err::<u128, IoError>(IoError::Conflict)));
        assert!(matches!(
            admit.next(failed),
            Err(AdmitQueryError::Unavailable { .. })
        ));
        let mut expired = AdmitQueryOperation::new(grant(GrantOwner::Node), read("runs/a.csv"));
        expired.stamp(100);
        assert_eq!(expired.first(), Err(AdmitQueryError::Expired));
    }
}
