//! Plans or applies a bucket rename when the caller may write every key and no release pins it.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::BTreeSet;

use aruna_core::bucket_read::{GetBucketError, GetBucketOperation};
use aruna_core::calls::{IoCall, IoError, IoResult, Next};
use aruna_core::id::NodeId;
use aruna_core::operation::Operation;
use aruna_core::structs::identity::auth::{AuthContext, Permission};
use aruna_core::structs::identity::realm::RealmId;
use aruna_core::structs::storage::blob::BucketInfo;
use aruna_core::structs::storage::release::MembershipQuery;
use aruna_core::types::GroupId;
use thiserror::Error;
use ulid::Ulid;

use crate::s3::bucket::rename::{
    RenameError, RenameInput, RenameKeysOperation, RenamePlan, RenameReleaseFence, renamed_key,
};
use crate::transfer::pinned::{PinnedError, ReleaseGuards, VersionPinsOperation};
use crate::transfer::release::BucketScope;
use aruna_ops_identity::auth::error::AuthorizeError;
use aruna_ops_identity::auth::request_authorization::{BucketAccess, BucketAccessOperation};

#[derive(Debug, Error, PartialEq)]
pub enum AuthorizedRenameError {
    #[error(transparent)]
    Rename(#[from] RenameError),
    /// A release pins a moved version, or the releases could not all be checked.
    #[error(transparent)]
    Pinned(#[from] PinnedError),
}

impl From<IoError> for AuthorizedRenameError {
    fn from(error: IoError) -> Self {
        Self::Rename(error.into())
    }
}

type RenameTurn = Result<Next<RenamePlan>, AuthorizedRenameError>;

#[derive(Clone, Copy, Debug, PartialEq)]
enum Step {
    Access,
    Preview,
    Bucket,
    Pins,
    Apply,
}

/// Plans or applies a rename with WRITE on every old and new key and no pinned moved version.
#[derive(Debug, PartialEq)]
pub struct AuthorizedRenameOperation {
    auth: AuthContext,
    input: Option<RenameInput>,
    from: String,
    to: String,
    access: Option<BucketAccess>,
    bucket: String,
    scope: (RealmId, GroupId, NodeId),
    step: Step,
    queries: Vec<MembershipQuery>,
}

impl AuthorizedRenameOperation {
    pub fn new(auth: &AuthContext, input: RenameInput) -> Self {
        Self {
            auth: auth.clone(),
            from: input.from.clone(),
            to: input.to.clone(),
            bucket: input.bucket.clone(),
            scope: (input.realm_id, input.group_id, input.node_id),
            input: Some(input),
            access: None,
            step: Step::Access,
            queries: Vec::new(),
        }
    }

    fn permits(&self, from: &str, to: &str) -> bool {
        let allowed = |key: &str| {
            (self.access.as_ref())
                .is_some_and(|access| access.allows(Some(key), &Permission::WRITE))
        };
        allowed(from) && allowed(to)
    }

    fn access_loaded(&mut self, loaded: Result<BucketAccess, AuthorizeError>) -> RenameTurn {
        self.access = Some(loaded.map_err(access_error)?);
        let input = self.input.take().ok_or(RenameError::Unexpected("Access"))?;
        let denied = (input.keys.iter().flatten()).any(|key| {
            renamed_key(&self.from, &self.to, key).is_some_and(|to| !self.permits(key, &to))
        }) || (input.pairs.iter()).any(|(from, to)| !self.permits(from, to));
        if denied {
            return Err(RenameError::Forbidden.into());
        }
        if !input.apply {
            self.step = Step::Apply;
            return Ok(Next::Call(IoCall::child(RenameKeysOperation::new(input))));
        }
        let preview = RenameInput {
            apply: false,
            ..input.clone()
        };
        self.input = Some(input);
        self.step = Step::Preview;
        Ok(Next::Call(IoCall::child(RenameKeysOperation::new(preview))))
    }

    fn previewed(&mut self, plan: RenamePlan) -> RenameTurn {
        if !plan
            .items
            .iter()
            .all(|item| self.permits(&item.from, &item.to))
        {
            return Err(RenameError::Forbidden.into());
        }
        let conflicts: Vec<String> = (plan.items.iter())
            .filter_map(|item| {
                let conflict = item.conflict.as_ref()?;
                Some(format!("`{}`: {conflict}", item.from))
            })
            .take(5)
            .collect();
        if !conflicts.is_empty() {
            return Err(RenameError::Conflict(conflicts.join("; ")).into());
        }
        let queries: Vec<MembershipQuery> = (plan.items.iter())
            .flat_map(|item| {
                (item.versions.iter()).map(|version_id| MembershipQuery {
                    key: item.from.clone(),
                    version_id: *version_id,
                })
            })
            .collect();
        if queries.is_empty() {
            let input = self
                .input
                .take()
                .ok_or(RenameError::Unexpected("Preview"))?;
            self.step = Step::Apply;
            let rename =
                RenameKeysOperation::new(input).with_release_fence(RenameReleaseFence::default());
            return Ok(Next::Call(IoCall::child(rename)));
        }
        self.queries = queries;
        self.step = Step::Bucket;
        Ok(Next::Call(IoCall::child(GetBucketOperation::new(
            self.bucket.clone(),
        ))))
    }

    fn bucket_read(&mut self, outcome: Result<BucketInfo, GetBucketError>) -> RenameTurn {
        let info = outcome.map_err(|error| match error {
            GetBucketError::NotFound => RenameError::NotFound,
            GetBucketError::StorageError(error) => RenameError::Storage(error),
            GetBucketError::ConversionError(error) => RenameError::Conversion(error),
            GetBucketError::InvalidStateEvent { .. } | GetBucketError::Incomplete => {
                RenameError::Unexpected("Bucket")
            }
        })?;
        if info.group_id != self.scope.1 {
            return Err(RenameError::NotFound.into());
        }
        let scope = BucketScope {
            realm_id: self.scope.0,
            node_id: self.scope.2,
            bucket: &self.bucket,
            info: &info,
        };
        let pins = VersionPinsOperation::new(scope, &self.auth, self.queries.clone());
        self.step = Step::Pins;
        Ok(Next::Call(IoCall::child(pins)))
    }

    fn pins_checked(
        &mut self,
        outcome: Result<(Vec<bool>, ReleaseGuards), PinnedError>,
    ) -> RenameTurn {
        let (pins, guards) = outcome?;
        if let Some((query, _)) = self.queries.iter().zip(pins).find(|(_, pin)| *pin) {
            return Err(PinnedError::Version {
                key: query.key.clone(),
                version_id: query.version_id,
            }
            .into());
        }
        let checked: BTreeSet<(String, Ulid)> = (self.queries.iter())
            .map(|query| (query.key.clone(), query.version_id))
            .collect();
        let fence = RenameReleaseFence { guards, checked };
        let input = self.input.take().ok_or(RenameError::Unexpected("Pins"))?;
        self.step = Step::Apply;
        let rename = RenameKeysOperation::new(input).with_release_fence(fence);
        Ok(Next::Call(IoCall::child(rename)))
    }

    fn applied(&mut self, plan: RenamePlan) -> RenameTurn {
        match plan
            .items
            .iter()
            .all(|item| self.permits(&item.from, &item.to))
        {
            true => Ok(Next::Done(plan)),
            false => Err(RenameError::Forbidden.into()),
        }
    }
}

/// A denial by role or policy is a verdict; other failures are not.
fn access_error(error: AuthorizeError) -> RenameError {
    match error {
        AuthorizeError::PermissionDenied | AuthorizeError::Policy(_) => RenameError::Forbidden,
        AuthorizeError::Storage(error) => RenameError::Storage(error),
        AuthorizeError::CheckFailed(message) => RenameError::Authorization(message),
    }
}

impl Operation for AuthorizedRenameOperation {
    type Output = RenamePlan;
    type Error = AuthorizedRenameError;

    fn first(&mut self) -> RenameTurn {
        let load = BucketAccessOperation::new(&self.auth, self.scope, &self.bucket);
        Ok(Next::Call(IoCall::child(load)))
    }

    fn next(&mut self, result: IoResult) -> RenameTurn {
        match self.step {
            Step::Access => self.access_loaded(result.child::<BucketAccess, AuthorizeError>()?),
            Step::Preview => self.previewed(result.child::<RenamePlan, RenameError>()??),
            Step::Bucket => self.bucket_read(result.child::<BucketInfo, GetBucketError>()?),
            Step::Pins => {
                self.pins_checked(result.child::<(Vec<bool>, ReleaseGuards), PinnedError>()?)
            }
            Step::Apply => self.applied(result.child::<RenamePlan, RenameError>()??),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::s3::bucket::rename::tests::{
        BUCKET, access, get, group, head_key, input, object, realm, setup,
    };
    use crate::tests::calls::record_node as node;
    use aruna_core::calls::ChildOutcome;
    use aruna_core::keyspaces::{BLOB_HEAD_KEYSPACE, BUCKET_RELEASE_KEYSPACE};
    use aruna_core::structs::storage::format::Compression;
    use aruna_runner::driver::{DriverContext, drive};
    use std::time::SystemTime;

    fn child<T, E>(outcome: Result<T, E>) -> IoResult
    where
        T: Send + std::fmt::Debug + PartialEq + 'static,
        E: Send + std::fmt::Debug + PartialEq + 'static,
    {
        IoResult::Child(ChildOutcome::new(outcome))
    }

    fn bucket_info() -> BucketInfo {
        BucketInfo {
            group_id: group(),
            created_at: SystemTime::UNIX_EPOCH,
            created_by: Default::default(),
            cors_configuration: None,
            storage_routing: Vec::new(),
            placement_policies: Vec::new(),
            placement_policy_generation: 0,
            compression: Compression::Off,
            distribution: None,
        }
    }

    async fn to_pins(
        context: &DriverContext,
        auth: &AuthContext,
        key: &str,
        versions: &[Ulid],
    ) -> AuthorizedRenameOperation {
        let mut operation =
            AuthorizedRenameOperation::new(auth, input("a/", "b/", Some(vec![key]), true));
        operation.first().unwrap();
        let access = drive(
            BucketAccessOperation::new(auth, (realm(), group(), node(4)), BUCKET),
            context,
        )
        .await
        .unwrap();
        operation
            .next(child(Ok::<_, AuthorizeError>(access)))
            .unwrap();
        let plan = RenamePlan {
            items: vec![crate::s3::bucket::rename::RenameItem {
                from: key.to_string(),
                to: format!("b/{}", key.strip_prefix("a/").unwrap_or(key)),
                versions: versions.to_vec(),
                ..Default::default()
            }],
            truncated: false,
        };
        operation.next(child(Ok::<_, RenameError>(plan))).unwrap();
        let turn = operation
            .next(child(Ok::<_, GetBucketError>(bucket_info())))
            .unwrap();
        assert!(matches!(turn, Next::Call(IoCall::Child(_))));
        assert_eq!(operation.step, Step::Pins);
        operation
    }

    #[tokio::test]
    async fn denies_blocked_keys() {
        let (_directory, context) = setup().await;
        let auth = access(&context).await;
        let (v1, v2) = (Ulid::from_parts(10, 1), Ulid::from_parts(11, 1));
        object(&context, "a/x", &[v1], false).await;
        object(&context, "secret/y", &[v2], false).await;

        let open = drive(
            AuthorizedRenameOperation::new(&auth, input("a/", "b/", None, false)),
            &context,
        )
        .await;
        assert_eq!(open.unwrap().items.len(), 1);
        let cases = [
            input("", "archive/", None, false),
            input("secret/", "open/", Some(vec!["secret/y"]), true),
            input("a/", "secret/", None, false),
            input("a/", "secret/", Some(vec!["a/x"]), true),
        ];
        for case in cases {
            let result = drive(
                AuthorizedRenameOperation::new(&auth, case.clone()),
                &context,
            )
            .await;
            assert_eq!(
                result,
                Err(AuthorizedRenameError::Rename(RenameError::Forbidden)),
                "{case:?}"
            );
        }
        let moved = drive(
            AuthorizedRenameOperation::new(&auth, input("a/", "b/", Some(vec!["a/x"]), true)),
            &context,
        )
        .await
        .unwrap();
        assert_eq!(moved.items[0].to, "b/x");
        assert!(
            get(&context, BLOB_HEAD_KEYSPACE, head_key("a/x"))
                .await
                .is_none()
        );
        assert!(
            get(&context, BLOB_HEAD_KEYSPACE, head_key("b/x"))
                .await
                .is_some()
        );
    }

    #[tokio::test]
    async fn refuses_pinned_versions() {
        let (_directory, context) = setup().await;
        let auth = access(&context).await;
        let (v1, v2) = (Ulid::from_parts(10, 1), Ulid::from_parts(11, 1));
        let pinned = PinnedError::Version {
            key: "a/x".to_string(),
            version_id: v1,
        };
        let refused = to_pins(&context, &auth, "a/x", &[v1, v2])
            .await
            .next(child(Ok::<_, PinnedError>((
                vec![true, false],
                ReleaseGuards::new(),
            ))));
        assert_eq!(refused, Err(AuthorizedRenameError::Pinned(pinned)));

        let down = PinnedError::Unchecked("a release crate could not be read".to_string());
        let unchecked = to_pins(&context, &auth, "a/x", &[v1, v2])
            .await
            .next(child(Err::<(Vec<bool>, ReleaseGuards), _>(down.clone())));
        assert_eq!(unchecked, Err(AuthorizedRenameError::Pinned(down)));

        let marker = aruna_core::structs::storage::bucket_metadata::release_marker(BUCKET);
        let guards: ReleaseGuards =
            vec![(BUCKET_RELEASE_KEYSPACE.to_string(), marker.into(), None)];
        let mut op = to_pins(&context, &auth, "a/x", &[v1, v2]).await;
        let next = op.next(child(Ok::<_, PinnedError>((vec![false, false], guards))));
        assert!(matches!(next, Ok(Next::Call(IoCall::Child(_)))));
        assert_eq!(op.step, Step::Apply);
    }
}
