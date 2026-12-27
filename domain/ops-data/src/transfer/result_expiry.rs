//! Expires materialized query results: an open intent is written before the worker starts, and
//! the sweep closes each due intent before it purges exactly the version that intent published.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::VecDeque;
use std::time::Duration;

use aruna_core::bucket_read::{GetBucketError, GetBucketOperation};
use aruna_core::calls::{IoCall, IoError, IoResult, Next};
use aruna_core::errors::ConversionError;
use aruna_core::id::NodeId;
use aruna_core::keyspaces::RESULT_EXPIRY_KEYSPACE;
use aruna_core::operation::{Operation, TransactionMode};
use aruna_core::query::{IntentState, ResultIntent};
use aruna_core::rows::read_row;
use aruna_core::structs::identity::auth::AuthContext;
use aruna_core::structs::identity::realm::RealmId;
use aruna_core::structs::storage::blob::BucketInfo;
use aruna_core::structs::storage::release::MembershipQuery;
use aruna_core::types::{Key, Value};
use aruna_core::user::id::UserId;
use thiserror::Error;
use tracing::warn;
use ulid::Ulid;

use crate::transfer::unpinned::{
    PurgeOutcome, PurgeVersionsError, PurgeVersionsInput, PurgeVersionsOperation,
};

/// Intent rows one sweep pass looks at.
const EXPIRY_PAGE: usize = 64;
/// How often the sweep runs while no result is due sooner.
pub const EXPIRY_INTERVAL: Duration = Duration::from_secs(60);

#[derive(Debug, Error, PartialEq)]
pub enum ResultExpiryError {
    #[error(transparent)]
    Io(#[from] IoError),
    #[error(transparent)]
    Conversion(#[from] ConversionError),
    #[error("a result intent exists already")]
    IntentExists,
}

/// Writes the open intent of a result that expires at `expires_at_ms`, before its worker starts.
#[derive(Debug, PartialEq)]
pub struct OpenIntentOperation {
    key: Vec<u8>,
    intent: ResultIntent,
    checked: bool,
}

impl OpenIntentOperation {
    pub fn new(expires_at_ms: u64, intent: ResultIntent) -> Self {
        Self {
            key: ResultIntent::key(expires_at_ms, intent.query_id),
            intent,
            checked: false,
        }
    }

    /// The intent row key the result's publication is fenced on.
    pub fn key(&self) -> &[u8] {
        &self.key
    }
}

impl Operation for OpenIntentOperation {
    type Output = ();
    type Error = ResultExpiryError;

    fn first(&mut self) -> Result<Next<()>, ResultExpiryError> {
        Ok(Next::Call(read_row(
            RESULT_EXPIRY_KEYSPACE,
            self.key.clone(),
        )))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<()>, ResultExpiryError> {
        if self.checked {
            result.done()?;
            return Ok(Next::Done(()));
        }
        if result.value()?.is_some() {
            return Err(ResultExpiryError::IntentExists);
        }
        self.checked = true;
        let row = (
            RESULT_EXPIRY_KEYSPACE,
            Key::from(self.key.clone()),
            Value::from(self.intent.to_bytes()?),
        );
        Ok(Next::Call(IoCall::Write(vec![row])))
    }

    fn transaction(&self) -> TransactionMode {
        TransactionMode::Write
    }
}

/// Moves one intent to closing in one transaction with the read of its published row, so a
/// publication either landed before and is purged, or fails its fence after.
#[derive(Debug, PartialEq)]
struct CloseIntentOperation {
    key: Vec<u8>,
    intent: Option<ResultIntent>,
}

impl Operation for CloseIntentOperation {
    /// The closed intent, `None` when the row is gone.
    type Output = Option<ResultIntent>;
    type Error = ResultExpiryError;

    fn first(&mut self) -> Result<Next<Self::Output>, ResultExpiryError> {
        let reads = vec![
            (RESULT_EXPIRY_KEYSPACE, Key::from(self.key.clone())),
            (
                RESULT_EXPIRY_KEYSPACE,
                Key::from(ResultIntent::published_key(&self.key)),
            ),
        ];
        Ok(Next::Call(IoCall::Read(reads)))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<Self::Output>, ResultExpiryError> {
        if let Some(intent) = self.intent.take() {
            result.done()?;
            return Ok(Next::Done(Some(intent)));
        }
        let values = result.values()?;
        let (Some(Some(intent)), published) = (values.first(), values.get(1).cloned().flatten())
        else {
            return Ok(Next::Done(None));
        };
        let mut intent = ResultIntent::from_bytes(intent)?;
        if intent.state != IntentState::Open {
            return Ok(Next::Done(Some(intent)));
        }
        let version_id =
            published.map(|value| <[u8; 16]>::try_from(value.as_ref()).map(Ulid::from_bytes));
        let version_id = version_id.transpose().map_err(ConversionError::from)?;
        intent.state = IntentState::Closing { version_id };
        let row = (
            RESULT_EXPIRY_KEYSPACE,
            Key::from(self.key.clone()),
            Value::from(intent.to_bytes()?),
        );
        self.intent = Some(intent);
        Ok(Next::Call(IoCall::Write(vec![row])))
    }

    fn transaction(&self) -> TransactionMode {
        TransactionMode::Write
    }
}

/// What one sweep page did.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct ExpiryOutcome {
    /// Intents whose result is gone, or never published, and whose rows were dropped.
    pub expired: usize,
    /// Closed intents whose version stays for now, pinned by a release or not yet deleted.
    pub kept: usize,
    /// The page was full of due rows and more follow; the timer runs again at once.
    pub more: bool,
    /// The key the next page starts after, past the rows this one kept.
    pub next: Option<Vec<u8>>,
}

#[derive(Clone, Debug, PartialEq)]
enum Step {
    Page,
    Close(Vec<u8>),
    Bucket(Vec<u8>, ResultIntent, Ulid),
    Purge(Vec<u8>),
    Drop,
}

/// Closes and purges the due result intents of one page, oldest first, after `cursor`.
#[derive(Clone, Debug, PartialEq)]
pub struct ExpireResultsOperation {
    now_ms: u64,
    realm_id: RealmId,
    node_id: NodeId,
    after: Option<Key>,
    due: VecDeque<Vec<u8>>,
    step: Step,
    outcome: ExpiryOutcome,
}

type Turn = Result<Next<ExpiryOutcome>, ResultExpiryError>;
type PurgeOutcomes = Vec<(MembershipQuery, PurgeOutcome)>;

impl Operation for ExpireResultsOperation {
    type Output = ExpiryOutcome;
    type Error = ResultExpiryError;

    /// A child closes the intent first, and nothing changes a closed one.
    fn transaction(&self) -> TransactionMode {
        TransactionMode::Separate
    }

    fn first(&mut self) -> Turn {
        Ok(Next::Call(IoCall::Page {
            space: RESULT_EXPIRY_KEYSPACE,
            prefix: Key::from(Vec::new()),
            after: self.after.clone(),
            limit: EXPIRY_PAGE,
        }))
    }

    fn next(&mut self, result: IoResult) -> Turn {
        match std::mem::replace(&mut self.step, Step::Page) {
            Step::Page => self.page_read(result.page()?),
            Step::Close(key) => {
                let intent = result.child::<Option<ResultIntent>, ResultExpiryError>()??;
                self.closed(key, intent)
            }
            Step::Bucket(key, intent, version_id) => {
                let info = match result.child::<BucketInfo, GetBucketError>()? {
                    Ok(info) => Some(info),
                    Err(GetBucketError::NotFound) => None,
                    Err(error) => {
                        warn!(%error, "A query result bucket could not be read");
                        self.outcome.kept += 1;
                        return self.next_intent();
                    }
                };
                self.bucket_read(key, intent, version_id, info)
            }
            Step::Purge(key) => {
                let outcome = result.child::<PurgeOutcomes, PurgeVersionsError>()?;
                self.purged(key, outcome)
            }
            Step::Drop => {
                result.done()?;
                self.outcome.expired += 1;
                self.next_intent()
            }
        }
    }
}

impl ExpireResultsOperation {
    pub fn new(
        now_ms: u64,
        (realm_id, node_id): (RealmId, NodeId),
        cursor: Option<Vec<u8>>,
    ) -> Self {
        Self {
            now_ms,
            realm_id,
            node_id,
            after: cursor.map(Key::from),
            due: VecDeque::new(),
            step: Step::Page,
            outcome: ExpiryOutcome::default(),
        }
    }

    fn page_read(&mut self, (rows, next): (Vec<(Key, Value)>, Option<Key>)) -> Turn {
        let mut later = false;
        for (key, _) in rows {
            if !ResultIntent::is_intent(&key) {
                continue;
            }
            match ResultIntent::due_at(&key) {
                Some(due) if due <= self.now_ms => self.due.push_back(key.to_vec()),
                _ => {
                    later = true;
                    break;
                }
            }
        }
        // Keys sort by due time, so the first later row ends the pass and the next pass starts
        // over, meeting the rows it kept again.
        self.outcome.next = next.filter(|_| !later).map(|key| key.to_vec());
        self.outcome.more = self.outcome.next.is_some();
        self.next_intent()
    }

    fn next_intent(&mut self) -> Turn {
        let Some(key) = self.due.pop_front() else {
            return Ok(Next::Done(std::mem::take(&mut self.outcome)));
        };
        self.step = Step::Close(key.clone());
        let close = CloseIntentOperation { key, intent: None };
        Ok(Next::Call(IoCall::child(close)))
    }

    fn closed(&mut self, key: Vec<u8>, intent: Option<ResultIntent>) -> Turn {
        // Nothing was published, or the row is gone: only the rows remain to drop.
        let Some((intent, version_id)) = intent.and_then(|intent| match intent.state {
            IntentState::Closing {
                version_id: Some(version_id),
            } => Some((intent, version_id)),
            _ => None,
        }) else {
            return self.drop_rows(key);
        };
        let read = GetBucketOperation::new(intent.bucket.clone());
        self.step = Step::Bucket(key, intent, version_id);
        Ok(Next::Call(IoCall::child(read)))
    }

    fn bucket_read(
        &mut self,
        key: Vec<u8>,
        intent: ResultIntent,
        version_id: Ulid,
        info: Option<BucketInfo>,
    ) -> Turn {
        let Some(info) = info.filter(|info| info.group_id == intent.group_id) else {
            return self.drop_rows(key);
        };
        // The nil user only names the deleter; it is never authorized for anything.
        let auth = AuthContext::new(UserId::nil(self.realm_id), self.realm_id);
        let purge = PurgeVersionsOperation::new(PurgeVersionsInput {
            realm_id: self.realm_id,
            node_id: self.node_id,
            bucket: intent.bucket,
            info,
            auth,
            candidates: vec![MembershipQuery {
                key: intent.key,
                version_id,
            }],
            fences: Vec::new(),
            table: None,
        });
        self.step = Step::Purge(key);
        Ok(Next::Call(IoCall::child(purge)))
    }

    /// Drops the rows once the version is gone; a pinned or failed delete keeps the intent closed
    /// for a later pass.
    fn purged(&mut self, key: Vec<u8>, outcome: Result<PurgeOutcomes, PurgeVersionsError>) -> Turn {
        let outcomes = match outcome {
            Ok(outcomes) => outcomes,
            Err(error) => {
                warn!(%error, "A query result stays until a later expiry pass");
                Vec::new()
            }
        };
        let purged = !outcomes.is_empty()
            && (outcomes.iter()).all(|(_, outcome)| *outcome == PurgeOutcome::Purged);
        if purged {
            return self.drop_rows(key);
        }
        for (_, outcome) in &outcomes {
            if let PurgeOutcome::Failed(error) = outcome {
                warn!(%error, "A query result stays until a later expiry pass");
            }
        }
        self.outcome.kept += 1;
        self.next_intent()
    }

    fn drop_rows(&mut self, key: Vec<u8>) -> Turn {
        let space = RESULT_EXPIRY_KEYSPACE;
        let deletes = vec![
            (space, Key::from(ResultIntent::published_key(&key))),
            (space, Key::from(key)),
        ];
        self.step = Step::Drop;
        Ok(Next::Call(IoCall::Delete(deletes)))
    }
}

#[cfg(test)]
#[path = "result_expiry_tests.rs"]
mod tests;
