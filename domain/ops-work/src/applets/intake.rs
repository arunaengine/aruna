//! Takes in what a visitor or guest hands an applet, an uploaded file or a submitted form, and
//! writes it as the applet's own account below the visitor's folder of the submission folder.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::BTreeSet;

use aruna_core::applet::record::{
    Access, Applet, Folder, SubmissionFile, SubmissionReceipt, submission_key,
};
use aruna_core::applet::usage::caps;
use aruna_core::bucket_read::{GetBucketError, GetBucketOperation};
use aruna_core::calls::{IoCall, IoError, IoResult, Next};
use aruna_core::git::{GitNode, StoredObject};
use aruna_core::keyspaces::APPLETS_KEYSPACE;
use aruna_core::operation::{Operation, TransactionMode};
use aruna_core::plugin_runs::{SourceEvent, journal_entries};
use aruna_core::structs::identity::auth::{AuthContext, PathRestriction, Permission};
use aruna_core::structs::identity::features::Feature;
use aruna_core::structs::identity::realm::RealmId;
use aruna_core::structs::storage::blob::{BucketInfo, object_permission_path};
use aruna_ops_data::git::GitError;
use aruna_ops_data::git::objects::{Blob, put};
use aruna_ops_data::s3::object::head::{
    HeadObjectError, HeadObjectInput, HeadObjectOperation, HeadObjectResult,
};
use byteview::ByteView;

use super::release::git_error;
use super::visits::CountVisitOperation;
use super::{AppletError, allowed, authorize_path, feature_answer, feature_call};

/// Who hands something in: a visitor or guest by its pseudonym.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Visit {
    pub pseudonym: String,
    pub guest: bool,
}

/// The context the applet's account acts in, restricted to exactly the paths of its role.
pub fn applet_auth(applet: &Applet, realm_id: RealmId) -> Option<AuthContext> {
    let account = applet.account.filter(|_| applet.role_id.is_some())?;
    let restrictions = (applet.role_paths(realm_id, applet.host_node).into_iter())
        .map(|(pattern, permission)| PathRestriction {
            pattern,
            permission,
        })
        .collect();
    Some(AuthContext {
        user_id: account,
        realm_id,
        path_restrictions: Some(restrictions),
        session: None,
    })
}

/// The key one hand-in gets: below the visitor's folder, named by its time and its name.
pub fn intake_key(folder: &Folder, pseudonym: &str, now_ms: u64, name: &str) -> String {
    let prefix = folder.prefix.trim_end_matches('/');
    let name = name.rsplit('/').next().unwrap_or_default();
    match prefix {
        "" => format!("{pseudonym}/{now_ms:013}-{name}"),
        prefix => format!("{prefix}/{pseudonym}/{now_ms:013}-{name}"),
    }
}

#[derive(Debug, PartialEq)]
enum IntakeStep {
    Feature,
    Count,
    Verify(Box<SubmissionFile>),
    Bucket,
    Allowed(Box<BucketInfo>),
    Put,
    GiveBack(String),
    Receipt(Box<StoredObject>),
}

/// Writes one hand-in of `visit` to a live applet's submission folder, after counting it
/// against the visitor's caps. The applet's account must hold WRITE there.
#[derive(Debug, PartialEq)]
pub struct IntakeOperation {
    node: GitNode,
    disabled_features: BTreeSet<Feature>,
    applet: Applet,
    visit: Visit,
    name: String,
    size: u64,
    body: Option<Blob>,
    submission: Option<Vec<SubmissionFile>>,
    verified: Vec<SubmissionFile>,
    auth: Option<AuthContext>,
    key: String,
    now_ms: u64,
    counted_ms: u64,
    step: IntakeStep,
}

impl IntakeOperation {
    pub fn new(
        node: &GitNode,
        applet: &Applet,
        visit: Visit,
        (name, size, body): (&str, u64, Blob),
    ) -> Self {
        Self {
            node: node.clone(),
            disabled_features: BTreeSet::new(),
            applet: applet.clone(),
            visit,
            name: name.to_string(),
            size,
            body: Some(body),
            submission: None,
            verified: Vec::new(),
            auth: None,
            key: String::new(),
            now_ms: 0,
            counted_ms: 0,
            step: IntakeStep::Feature,
        }
    }

    pub fn with_disabled_features(mut self, disabled: BTreeSet<Feature>) -> Self {
        self.disabled_features = disabled;
        self
    }

    /// Marks this intake as a form submission with optional visitor upload references to verify,
    /// persisting a submission receipt and journaling `SourceKind::AppletSubmission`.
    pub fn with_submission(mut self, files: Vec<SubmissionFile>) -> Self {
        self.submission = Some(files);
        self
    }

    fn folder(&self) -> Result<&Folder, AppletError> {
        (self.applet.grants.submissions.as_ref()).ok_or(AppletError::Forbidden)
    }

    fn next_verify(&mut self) -> Result<Next<StoredObject>, AppletError> {
        let folder = self.folder()?.clone();
        if let Some(file) = self.submission.as_mut().and_then(Vec::pop) {
            let prefix = match folder.prefix.trim_end_matches('/') {
                "" => format!("{}/", self.visit.pseudonym),
                prefix => format!("{prefix}/{}/", self.visit.pseudonym),
            };
            if file.bucket != folder.bucket
                || !file.key.starts_with(&prefix)
                || file.key.contains("..")
            {
                return Err(AppletError::Forbidden);
            }
            let head = HeadObjectOperation::new(HeadObjectInput {
                bucket: file.bucket.clone(),
                key: file.key.clone(),
                version_id: Some(file.version_id),
            });
            self.step = IntakeStep::Verify(Box::new(file));
            return Ok(Next::Call(IoCall::child(head)));
        }
        self.key = intake_key(&folder, &self.visit.pseudonym, self.now_ms, &self.name);
        self.step = IntakeStep::Bucket;
        Ok(Next::Call(IoCall::child(GetBucketOperation::new(
            folder.bucket,
        ))))
    }

    /// The most bytes one hand-in of this visitor may hold.
    fn max_bytes(&self) -> Option<u64> {
        match (&self.applet.guests, self.visit.guest) {
            (Some(policy), true) => Some(policy.file_bytes),
            (None, true) => Some(0),
            (_, false) => self.applet.grants.limits.upload_bytes,
        }
    }
}

impl Operation for IntakeOperation {
    type Output = StoredObject;
    type Error = AppletError;

    /// The receipt and its event are new rows of this hand-in.
    fn transaction(&self) -> TransactionMode {
        TransactionMode::Separate
    }

    fn stamp(&mut self, now_ms: u64) {
        self.now_ms = now_ms;
    }

    fn first(&mut self) -> Result<Next<StoredObject>, AppletError> {
        self.folder()?;
        let realm_id = self
            .node
            .ids
            .map(|(_, realm)| realm)
            .ok_or(IoError::Unfinished)?;
        self.auth = Some(applet_auth(&self.applet, realm_id).ok_or(AppletError::Forbidden)?);
        if let Some(max) = self.max_bytes().filter(|max| self.size > *max) {
            return Err(AppletError::TooLarge(format!(
                "a hand-in holds at most {max} bytes"
            )));
        }
        self.step = IntakeStep::Feature;
        Ok(Next::Call(feature_call(
            realm_id,
            self.applet.group_id,
            &self.disabled_features,
        )))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<StoredObject>, AppletError> {
        match std::mem::replace(&mut self.step, IntakeStep::Put) {
            IntakeStep::Feature => {
                feature_answer(result)?;
                let caps = caps(&self.applet, self.visit.guest);
                let count =
                    CountVisitOperation::new(self.applet.applet_id, &self.visit.pseudonym, caps);
                let count = count.at(self.now_ms);
                self.counted_ms = self.now_ms;
                self.step = IntakeStep::Count;
                Ok(Next::Call(IoCall::child(count)))
            }
            IntakeStep::Count => {
                result.child::<(), AppletError>()??;
                self.next_verify()
            }
            IntakeStep::Verify(file) => {
                match result.child::<HeadObjectResult, HeadObjectError>()? {
                    Ok(_) => self.verified.push(*file),
                    Err(
                        HeadObjectError::NoSuchKey
                        | HeadObjectError::NoSuchVersion
                        | HeadObjectError::DeleteMarker,
                    ) => {
                        return Err(AppletError::Invalid(format!(
                            "referenced upload `{}` does not exist",
                            file.key
                        )));
                    }
                    Err(error) => return Err(AppletError::Storage(error.to_string())),
                }
                self.next_verify()
            }
            IntakeStep::Bucket => {
                let bucket = match result.child::<BucketInfo, GetBucketError>()? {
                    Ok(bucket) if bucket.group_id == self.applet.group_id => bucket,
                    Ok(_) | Err(GetBucketError::NotFound) => return Err(AppletError::Forbidden),
                    Err(error) => return Err(AppletError::Storage(error.to_string())),
                };
                let auth = self.auth.as_ref().ok_or(IoError::Unfinished)?;
                let folder = self.folder()?;
                let applet = &self.applet;
                let path = object_permission_path(
                    auth.realm_id,
                    applet.group_id,
                    applet.host_node,
                    &folder.bucket,
                    &self.key,
                );
                let check = authorize_path(auth, &path, Permission::WRITE);
                self.step = IntakeStep::Allowed(Box::new(bucket));
                Ok(Next::Call(check))
            }
            IntakeStep::Allowed(bucket) => {
                if !allowed(result)? {
                    return Err(AppletError::Forbidden);
                }
                let auth = self.auth.as_ref().ok_or(IoError::Unfinished)?;
                let body = self.body.take().ok_or(IoError::Unfinished)?;
                let target = (self.folder()?.bucket.as_str(), *bucket);
                let scope = (self.node.node(), &self.node.routing);
                let object = (self.key.clone(), self.size, None);
                let write = put(scope, auth, target, object, body);
                Ok(Next::Call(IoCall::child(write)))
            }
            IntakeStep::Put => {
                let stored = match result.child::<StoredObject, GitError>()? {
                    // A full group or a placement rule is not the visitor's doing.
                    Err(GitError::WriteRefused(reason)) => {
                        let (id, visitor) = (self.applet.applet_id, &self.visit.pseudonym);
                        let give_back =
                            CountVisitOperation::giving_back(id, visitor, self.counted_ms);
                        self.step = IntakeStep::GiveBack(reason);
                        return Ok(Next::Call(IoCall::retry(give_back, &id.to_bytes())));
                    }
                    stored => stored.map_err(git_error)?,
                };
                // A plain upload of a guest gets a receipt too: it is the proof its expiry needs.
                if self.submission.is_none() && !self.visit.guest {
                    return Ok(Next::Done(stored));
                }
                let auth = self.auth.as_ref().ok_or(IoError::Unfinished)?;
                let outside_input = self.visit.guest
                    || self.applet.access == Access::Public
                    || self.applet.guests.is_some();
                let receipt = SubmissionReceipt {
                    applet_id: self.applet.applet_id,
                    version_id: stored.version_id,
                    pseudonym: self.visit.pseudonym.clone(),
                    guest: self.visit.guest,
                    outside_input,
                    bucket: stored.bucket.clone(),
                    key: stored.key.clone(),
                    files: std::mem::take(&mut self.verified),
                    created_at_ms: self.now_ms,
                };
                let path = object_permission_path(
                    auth.realm_id,
                    self.applet.group_id,
                    self.applet.host_node,
                    &stored.bucket,
                    &stored.key,
                );
                let event = SourceEvent::applet_submission(
                    self.applet.group_id,
                    path,
                    (self.applet.applet_id, stored.version_id),
                    self.applet.account,
                    self.now_ms,
                );
                let mut writes = match self.submission {
                    Some(_) => journal_entries(&event)?,
                    None => Vec::new(),
                };
                writes.push((
                    APPLETS_KEYSPACE,
                    submission_key(self.applet.applet_id, stored.version_id),
                    ByteView::from(receipt.to_bytes()?),
                ));
                self.step = IntakeStep::Receipt(Box::new(stored));
                Ok(Next::Call(IoCall::Write(writes)))
            }
            IntakeStep::GiveBack(reason) => {
                // The visitor hears why the file was refused also when the count stays.
                let _ = result.child::<(), AppletError>()?;
                Err(AppletError::Conflict(reason))
            }
            IntakeStep::Receipt(stored) => {
                result.done()?;
                Ok(Next::Done(*stored))
            }
        }
    }

    fn expected_error(error: &AppletError) -> bool {
        !matches!(error, AppletError::Storage(_))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use aruna_core::calls::ChildOutcome;
    use aruna_core::stream::BackendStream;
    use aruna_core::structs::storage::format::Compression;
    use aruna_core::structs::storage::routing::NodeRouting;
    use aruna_core::user::id::UserId;
    use aruna_ops_identity::auth::error::AuthorizeError;
    use aruna_ops_identity::realm::feature_gate::FeatureGateError;
    use std::time::UNIX_EPOCH;
    use ulid::Ulid;

    /// What the write of a hand-in leads to that ended with `written`.
    fn after_write(
        written: GitError,
    ) -> (IntakeOperation, Result<Next<StoredObject>, AppletError>) {
        let realm = RealmId([2; 32]);
        let account = UserId::new(Ulid::from_bytes([9; 16]), realm);
        let mut applet = super::super::change::tests::applet();
        applet.account = Some(account);
        applet.role_id = Some(Ulid::from_bytes([8; 16]));
        applet.grants.submissions = Some(Folder {
            bucket: "uploads".into(),
            prefix: String::new(),
        });
        let node = GitNode {
            ids: Some((applet.host_node, realm)),
            routing: NodeRouting::default(),
        };
        let visit = Visit {
            pseudonym: "ab".into(),
            guest: false,
        };
        let bucket = BucketInfo {
            group_id: applet.group_id,
            created_at: UNIX_EPOCH,
            created_by: account,
            cors_configuration: None,
            storage_routing: Vec::new(),
            placement_policies: Vec::new(),
            placement_policy_generation: 0,
            compression: Compression::Off,
            distribution: None,
        };
        let file = ("a.txt", 4, BackendStream::empty());
        let mut intake = IntakeOperation::new(&node, &applet, visit, file);
        intake.first().unwrap();
        for answer in [
            ChildOutcome::new(Ok::<(), FeatureGateError>(())),
            ChildOutcome::new(Ok::<(), AppletError>(())),
            ChildOutcome::new(Ok::<_, GetBucketError>(bucket)),
            ChildOutcome::new(Ok::<(), AuthorizeError>(())),
        ] {
            let next = intake.next(IoResult::Child(answer));
            assert!(matches!(next, Ok(Next::Call(IoCall::Child(_)))), "{next:?}");
        }
        let written = ChildOutcome::new(Err::<StoredObject, _>(written));
        let next = intake.next(IoResult::Child(written));
        (intake, next)
    }

    // A full group is not the visitor's doing, so the try is given back; a broken upload counts.
    #[test]
    fn refused_write_uncounted() {
        let (mut intake, next) = after_write(GitError::WriteRefused("full".into()));
        assert!(matches!(next, Ok(Next::Call(IoCall::Child(_)))), "{next:?}");
        let given = ChildOutcome::new(Ok::<(), AppletError>(()));
        let refused = AppletError::Conflict("full".into());
        assert_eq!(intake.next(IoResult::Child(given)), Err(refused));
        assert!(after_write(GitError::Invalid).1.is_err());
    }

    #[test]
    fn keys_stay_inside() {
        let folder = Folder {
            bucket: "uploads".into(),
            prefix: "bakta/".into(),
        };
        let key = intake_key(&folder, "ab", 42, "../../etc/reads.fasta");
        assert_eq!(key, "bakta/ab/0000000000042-reads.fasta");
        let root = Folder {
            bucket: "uploads".into(),
            prefix: String::new(),
        };
        assert_eq!(
            intake_key(&root, "ab", 1, "a.json"),
            "ab/0000000000001-a.json"
        );
    }
}
