//! Runs one task in a fresh query worker under its grant: the effect the runner hands to the
//! node's worker supervisor and the answer it sends back.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use aruna_core::calls::{IoCall, IoError, IoResult, Next};
use aruna_core::effects::Effect;
use aruna_core::events::Event;
use aruna_core::operation::Operation;
use aruna_core::query::{QueryEffect, QueryError, QueryGrant, QueryOutput, QueryTask, WorkClass};
use thiserror::Error;

/// Why a query task gave no output: the worker's own answer, or a fault of the run around it.
#[derive(Debug, Error, PartialEq)]
pub enum RunQueryError {
    #[error(transparent)]
    Query(#[from] QueryError),
    #[error(transparent)]
    Io(#[from] IoError),
}

/// Emits one query task and answers what its worker answered.
#[derive(Debug, PartialEq)]
pub struct RunQueryOperation {
    effect: Option<QueryEffect>,
}

impl RunQueryOperation {
    pub fn new(class: WorkClass, grant: QueryGrant, task: QueryTask) -> Self {
        Self {
            effect: Some(QueryEffect::Run {
                class,
                grant: Box::new(grant),
                task: Box::new(task),
            }),
        }
    }
}

impl Operation for RunQueryOperation {
    type Output = QueryOutput;
    type Error = RunQueryError;

    fn first(&mut self) -> Result<Next<QueryOutput>, RunQueryError> {
        let effect = self.effect.take().ok_or(IoError::Unfinished)?;
        Ok(Next::Call(IoCall::Effect(Box::new(Effect::Query(effect)))))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<QueryOutput>, RunQueryError> {
        match result.event()? {
            Event::Query(answer) => Ok(Next::Done((*answer)?)),
            _ => Err(IoError::Unfinished.into()),
        }
    }
}

#[cfg(test)]
mod tests {
    use aruna_core::structs::identity::auth::AuthContext;
    use aruna_core::structs::identity::realm::RealmId;
    use aruna_core::user::id::UserId;
    use ulid::Ulid;

    use super::*;

    fn operation() -> RunQueryOperation {
        let realm = RealmId::from_bytes([1; 32]);
        let grant = QueryGrant {
            auth: AuthContext::new(UserId::local(Ulid(5), realm), realm),
            reads: Vec::new(),
            write: None,
            expires_at_ms: 100,
            owner: aruna_core::query::GrantOwner::Node,
        };
        let task = QueryTask::CommitTable {
            metadata: "{}".to_string(),
            metadata_location: "s3://tables/m.json".to_string(),
            commit: "{}".to_string(),
        };
        RunQueryOperation::new(WorkClass::Catalog, grant, task)
    }

    fn answered(answer: Result<QueryOutput, QueryError>) -> IoResult {
        IoResult::Event(Box::new(Event::Query(Box::new(answer))))
    }

    #[test]
    fn answers_pass_through() {
        // The task goes out once as a query effect; the worker's answer, or its error, is the
        // outcome, and any other answer is a fault.
        let mut run = operation();
        assert!(matches!(run.first(), Ok(Next::Call(IoCall::Effect(_)))));
        let files = QueryOutput::Files { files: Vec::new() };
        assert_eq!(run.next(answered(Ok(files.clone()))), Ok(Next::Done(files)));
        assert!(run.first().is_err());
        let mut busy = operation();
        busy.first().unwrap();
        let refused = busy.next(answered(Err(QueryError::Busy)));
        assert_eq!(refused, Err(RunQueryError::Query(QueryError::Busy)));
        let mut odd = operation();
        odd.first().unwrap();
        assert!(matches!(
            odd.next(IoResult::Done),
            Err(RunQueryError::Io(_))
        ));
    }
}
