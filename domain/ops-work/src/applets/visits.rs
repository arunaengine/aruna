//! Counts what visitors and guests do with an applet and refuses what goes past their caps.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use aruna_core::applet::usage::{Caps, Window, usage_count, usage_key};
use aruna_core::calls::{IoCall, IoResult, Next};
use aruna_core::keyspaces::APPLETS_KEYSPACE;
use aruna_core::operation::{Operation, TransactionMode};
use aruna_core::types::{Key, Value};
use ulid::Ulid;

use super::AppletError;

/// Counts one action of `visitor` (a pseudonym) in one write transaction, so two edges never
/// both take the last allowed action.
#[derive(Clone, Debug, PartialEq)]
pub struct CountVisitOperation {
    applet_id: Ulid,
    visitor: String,
    caps: Caps,
    now_ms: u64,
    give_back: bool,
    rows: Vec<Key>,
}

impl CountVisitOperation {
    pub fn new(applet_id: Ulid, visitor: &str, caps: Caps) -> Self {
        Self {
            applet_id,
            visitor: visitor.to_string(),
            caps,
            now_ms: 0,
            give_back: false,
            rows: Vec::new(),
        }
    }

    /// Counts in the hour and day of `now_ms`, not in those of its own run.
    pub fn at(self, now_ms: u64) -> Self {
        Self { now_ms, ..self }
    }

    /// Takes one action counted at `counted_ms` off again, in the hour and day it was counted.
    pub fn giving_back(applet_id: Ulid, visitor: &str, counted_ms: u64) -> Self {
        Self {
            now_ms: counted_ms,
            give_back: true,
            ..Self::new(applet_id, visitor, Caps::default())
        }
    }
}

impl Operation for CountVisitOperation {
    type Output = ();
    type Error = AppletError;

    fn transaction(&self) -> TransactionMode {
        TransactionMode::Write
    }

    fn stamp(&mut self, now_ms: u64) {
        if self.now_ms == 0 {
            self.now_ms = now_ms;
        }
    }

    fn first(&mut self) -> Result<Next<()>, AppletError> {
        let (id, now) = (self.applet_id, self.now_ms);
        let hour = (Window::Hour, Window::Hour.start(now));
        let day = (Window::Day, Window::Day.start(now));
        self.rows = vec![
            usage_key(id, hour, Some(&self.visitor)),
            usage_key(id, day, Some(&self.visitor)),
            usage_key(id, day, None),
        ];
        let reads = (self.rows.iter())
            .map(|row| (APPLETS_KEYSPACE, row.clone()))
            .collect();
        Ok(Next::Call(IoCall::Read(reads)))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<()>, AppletError> {
        if self.rows.is_empty() {
            result.done()?;
            return Ok(Next::Done(()));
        }
        let counts: Vec<u32> = (result.values()?.iter())
            .map(|value| usage_count(value.as_deref()))
            .collect();
        let caps = [
            (self.caps.hourly, Window::Hour, "this hour"),
            (self.caps.daily, Window::Day, "today"),
            (
                self.caps.applet_daily,
                Window::Day,
                "today for the whole applet",
            ),
        ];
        // Of several used up limits the one that lasts longest names the wait.
        for ((cap, window, span), count) in caps.into_iter().zip(&counts).rev() {
            if cap.is_some_and(|cap| *count >= cap) {
                let left_ms = window.span_ms() - self.now_ms % window.span_ms();
                return Err(AppletError::Limited(
                    format!("the limit for {span} is used up"),
                    left_ms.div_ceil(1000),
                ));
            }
        }
        let writes = (std::mem::take(&mut self.rows).into_iter())
            .zip(counts)
            .map(|(row, count)| {
                let count = match self.give_back {
                    true => count.saturating_sub(1),
                    false => count + 1,
                };
                let value = Value::from(count.to_be_bytes().to_vec());
                (APPLETS_KEYSPACE, row, value)
            })
            .collect();
        Ok(Next::Call(IoCall::Write(writes)))
    }

    fn expected_error(error: &AppletError) -> bool {
        matches!(error, AppletError::Limited(..))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn turn(caps: Caps, stored: [u32; 3]) -> Result<Next<()>, AppletError> {
        let mut count = CountVisitOperation::new(Ulid::from_bytes([1; 16]), "ab", caps);
        count.stamp(5);
        count.first()?;
        let values = (stored.iter())
            .map(|count| Some(Value::from(count.to_be_bytes().to_vec())))
            .collect();
        count.next(IoResult::Values(values))
    }

    // A refused action leaves the hour and day it was counted in, also when they are over.
    #[test]
    fn gives_count_back() {
        let id = Ulid::from_bytes([1; 16]);
        let mut count = CountVisitOperation::new(id, "ab", Caps::default()).at(5);
        count.stamp(2 * Window::Day.span_ms());
        let mut back = CountVisitOperation::giving_back(id, "ab", 5);
        back.stamp(2 * Window::Day.span_ms());
        assert_eq!(back.first(), count.first());
        let stored = [2u32, 1, 0].map(|count| Some(Value::from(count.to_be_bytes().to_vec())));
        let Ok(Next::Call(IoCall::Write(writes))) = back.next(IoResult::Values(stored.into()))
        else {
            panic!("the counters are written");
        };
        let left: Vec<u32> = (writes.iter())
            .map(|(_, _, value)| usage_count(Some(value.as_ref())))
            .collect();
        assert_eq!(left, [1, 0, 0]);
    }

    // Each cap refuses once its window is used up; no cap counts without limit.
    #[test]
    fn caps_refuse_last() {
        let caps = Caps {
            hourly: Some(2),
            daily: Some(3),
            applet_daily: Some(10),
        };
        assert!(matches!(
            turn(caps, [1, 2, 9]),
            Ok(Next::Call(IoCall::Write(_)))
        ));
        let used = [
            ([2, 2, 0], 3600),
            ([1, 3, 0], 86400),
            ([0, 0, 10], 86400),
            ([2, 3, 0], 86400),
        ];
        for (stored, wait) in used {
            let refused = turn(caps, stored);
            assert!(matches!(refused, Err(AppletError::Limited(_, left)) if left == wait));
        }
        let open = Caps::default();
        assert!(matches!(
            turn(open, [99, 99, 99]),
            Ok(Next::Call(IoCall::Write(_)))
        ));
    }
}
