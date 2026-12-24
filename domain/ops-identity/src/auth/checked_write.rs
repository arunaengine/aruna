//! Checks a caller's permission once more in the transaction of the write it allows.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use aruna_core::calls::{IoCall, IoError, IoResult, Next};
use aruna_core::operation::{Operation, TransactionMode};

use crate::auth::check_permissions::CheckPermissionsConfig;

/// Runs `write` only while `check` still allows it. A change that another node sent can take the
/// right between the caller's check and this write, and other nodes would refuse the write then.
/// Answers `None` without a change when the right is gone; no check runs the write as it is.
#[derive(Debug, PartialEq)]
pub struct CheckedWrite<O> {
    check: Option<CheckPermissionsConfig>,
    write: O,
}

impl<O: Operation> Operation for CheckedWrite<O> {
    type Output = Option<O::Output>;
    type Error = O::Error;

    fn seed(&mut self, entropy: u128) {
        self.write.seed(entropy);
    }

    fn stamp(&mut self, now_ms: u64) {
        self.write.stamp(now_ms);
    }

    fn transaction(&self) -> TransactionMode {
        self.write.transaction()
    }

    fn conflict_retries() -> u32 {
        O::conflict_retries()
    }

    fn expected_error(error: &O::Error) -> bool {
        O::expected_error(error)
    }

    fn first(&mut self) -> Result<Next<Self::Output>, O::Error> {
        match self.check.as_ref().map(CheckPermissionsConfig::reads) {
            None => self.write.first().map(allowed),
            Some(Ok(reads)) => Ok(Next::Call(IoCall::Read(reads))),
            Some(Err(_)) => Ok(Next::Done(None)),
        }
    }

    fn next(&mut self, result: IoResult) -> Result<Next<Self::Output>, O::Error> {
        let Some(check) = self.check.take() else {
            return self.write.next(result).map(allowed);
        };
        let IoResult::Values(values) = result else {
            return Err(IoError::Unfinished.into());
        };
        // As for the caller's check, a check that fails denies.
        match check.allowed(values) {
            Ok(true) => self.write.first().map(allowed),
            Ok(false) | Err(_) => Ok(Next::Done(None)),
        }
    }

    fn abort(&mut self) -> Vec<IoCall> {
        self.write.abort()
    }

    fn rolled_back(&mut self) {
        self.write.rolled_back();
    }
}

impl<O> CheckedWrite<O> {
    pub fn new(check: Option<CheckPermissionsConfig>, write: O) -> Self {
        Self { check, write }
    }
}

fn allowed<T>(next: Next<T>) -> Next<Option<T>> {
    match next {
        Next::Call(call) => Next::Call(call),
        Next::Done(output) => Next::Done(Some(output)),
        Next::Wait => Next::Wait,
        Next::Then { output, calls } => Next::Then {
            output: Some(output),
            calls,
        },
    }
}
