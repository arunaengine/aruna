//! Checks the stored layout number before a node reads its rows, and marks a fresh store.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::cmp::Ordering;

use aruna_core::calls::{IoCall, IoError, IoResult, Next};
use aruna_core::keyspaces::{NODE_STATE_KEY, NODE_STATE_KEYSPACE};
use aruna_core::operation::{Operation, TransactionMode};
use aruna_core::structs::identity::node_layout::{
    LAYOUT_ROW, UnreadableLayout, decode_layout, encode_layout,
};
use aruna_core::types::Value;
use byteview::ByteView;

/// How a node starts on its database.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LayoutStart {
    /// The database holds the layout this build expects.
    Current,
    /// The database held no node state and no number. A marking check wrote and synced this
    /// build's number; a read-only check left the store as it was.
    Fresh,
}

/// Why a node does not start on its database.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum LayoutError {
    /// Older data, or data from before layout numbers when `stored` is `None`. No step before the
    /// beta brings it to `expected`.
    #[error("the database holds layout {}, this build expects {expected}", shown(.stored))]
    NeedsMigrate { stored: Option<u32>, expected: u32 },
    /// Data a newer build wrote, which this build must not read.
    #[error("the database holds layout {stored}, newer than layout {expected} of this build")]
    NeedsNewer { stored: u32, expected: u32 },
    /// Rows of an earlier build with the same number, in a keyspace no code reads any more.
    #[error("the database holds documents in an older form, with rows in {keyspace}")]
    OldForm { keyspace: &'static str },
    /// A node that the doctor migrated while a step of the whole realm is still open.
    #[error("the database was migrated, but the rights of its realm are not decided yet")]
    OpenMigration,
    /// Rows without a node identity or a number: no node database, so no new node starts there.
    #[error("the database holds rows but neither a node identity nor a layout number")]
    NoIdentity,
    #[error(transparent)]
    Unreadable(#[from] UnreadableLayout),
    #[error(transparent)]
    Io(#[from] IoError),
}

/// Reads the layout row and the identity row, then admits or refuses the start. A store with
/// neither is fresh: it gets the expected number, synced before any identity is written. A store
/// that holds other rows but neither of these is refused, when the caller says so in `with_rows`.
#[derive(Debug, PartialEq)]
pub struct CheckLayoutOperation {
    expected: u32,
    marks: bool,
    holds_rows: bool,
    retired: Option<&'static str>,
    state: State,
}

#[derive(Debug, PartialEq)]
enum State {
    Read,
    Written,
    Synced,
}

impl Operation for CheckLayoutOperation {
    type Output = LayoutStart;
    type Error = LayoutError;

    /// Runs alone when the node starts and syncs the number before an identity is written.
    fn transaction(&self) -> TransactionMode {
        TransactionMode::Separate
    }

    fn first(&mut self) -> Result<Next<LayoutStart>, LayoutError> {
        self.state = State::Read;
        Ok(Next::Call(IoCall::Read(vec![
            (NODE_STATE_KEYSPACE, ByteView::from(LAYOUT_ROW)),
            (NODE_STATE_KEYSPACE, ByteView::from(NODE_STATE_KEY)),
        ])))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<LayoutStart>, LayoutError> {
        match self.state {
            State::Read => self.decide(result.values()?),
            State::Written => {
                result.done()?;
                self.state = State::Synced;
                Ok(Next::Call(IoCall::Sync))
            }
            State::Synced => {
                result.done()?;
                Ok(Next::Done(LayoutStart::Fresh))
            }
        }
    }

    /// A refusal answers the check; only an unreadable row or a runner failure is a failure.
    fn expected_error(error: &LayoutError) -> bool {
        matches!(
            error,
            LayoutError::NeedsMigrate { .. }
                | LayoutError::NeedsNewer { .. }
                | LayoutError::OldForm { .. }
                | LayoutError::OpenMigration
                | LayoutError::NoIdentity
        )
    }
}

impl CheckLayoutOperation {
    /// A check against `expected`, the layout number of the running build.
    pub fn new(expected: u32) -> Self {
        Self {
            expected,
            marks: true,
            holds_rows: false,
            retired: None,
            state: State::Read,
        }
    }

    /// The same check without the write, for tools that must not mark a store the node marks at
    /// its first start: a fresh store passes unmarked.
    pub fn read_only(expected: u32) -> Self {
        Self {
            expected,
            marks: false,
            holds_rows: false,
            retired: None,
            state: State::Read,
        }
    }

    /// Tells the check whether the store holds any row, which the caller reads before it. A
    /// store with rows but neither the layout nor the identity row is then refused.
    pub fn with_rows(mut self, holds_rows: bool) -> Self {
        self.holds_rows = holds_rows;
        self
    }

    /// Names the retired keyspace the store holds rows in, if any, which the caller reads before
    /// it. Such a store is refused.
    pub fn with_retired(mut self, retired: Option<&'static str>) -> Self {
        self.retired = retired;
        self
    }

    /// Compares the stored number with the expected one, or writes it into a fresh store.
    fn decide(&mut self, values: Vec<Option<Value>>) -> Result<Next<LayoutStart>, LayoutError> {
        let [layout, identity] = <[_; 2]>::try_from(values).map_err(|_| IoError::Unexpected {
            expected: "IoResult::Values with two values",
            got: "IoResult::Values",
        })?;
        let expected = self.expected;
        match layout {
            Some(bytes) => {
                let stored = decode_layout(&bytes)?;
                match stored.cmp(&expected) {
                    Ordering::Equal => match self.retired {
                        Some(keyspace) => Err(LayoutError::OldForm { keyspace }),
                        None => Ok(Next::Done(LayoutStart::Current)),
                    },
                    Ordering::Less => Err(LayoutError::NeedsMigrate {
                        stored: Some(stored),
                        expected,
                    }),
                    Ordering::Greater => Err(LayoutError::NeedsNewer { stored, expected }),
                }
            }
            // Node state without a number predates layout numbers; the node never marks it itself.
            None if identity.is_some() => Err(LayoutError::NeedsMigrate {
                stored: None,
                expected,
            }),
            // Marking such rows would start a new node with a new identity over them.
            None if self.holds_rows => Err(LayoutError::NoIdentity),
            None if !self.marks => Ok(Next::Done(LayoutStart::Fresh)),
            None => {
                self.state = State::Written;
                let value = Value::from(encode_layout(expected).to_vec());
                let row = (NODE_STATE_KEYSPACE, ByteView::from(LAYOUT_ROW), value);
                Ok(Next::Call(IoCall::Write(vec![row])))
            }
        }
    }
}

/// A stored number, or `none` when the row is missing.
fn shown(stored: &Option<u32>) -> String {
    stored.map_or_else(|| "none".to_string(), |stored| stored.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn number(stored: u32) -> Option<Value> {
        Some(Value::from(encode_layout(stored).to_vec()))
    }

    fn stored_state() -> Option<Value> {
        Some(Value::from(b"identity".to_vec()))
    }

    /// The check for layout 3 after its first call, answered with `layout` and `identity`.
    fn checked(
        layout: Option<Value>,
        identity: Option<Value>,
    ) -> Result<Next<LayoutStart>, LayoutError> {
        let mut operation = CheckLayoutOperation::new(3);
        operation.first().unwrap();
        operation.next(IoResult::Values(vec![layout, identity]))
    }

    #[test]
    fn reads_both_rows() {
        let mut operation = CheckLayoutOperation::new(3);
        let read = IoCall::Read(vec![
            (NODE_STATE_KEYSPACE, ByteView::from(LAYOUT_ROW)),
            (NODE_STATE_KEYSPACE, ByteView::from(NODE_STATE_KEY)),
        ]);
        assert_eq!(operation.first(), Ok(Next::Call(read)));
    }

    #[test]
    fn equal_number_starts() {
        assert_eq!(
            checked(number(3), stored_state()),
            Ok(Next::Done(LayoutStart::Current))
        );
        // A store marked fresh that stopped before its identity was written starts again.
        assert_eq!(
            checked(number(3), None),
            Ok(Next::Done(LayoutStart::Current))
        );
    }

    #[test]
    fn older_form_refused() {
        let mut operation = CheckLayoutOperation::new(3).with_retired(Some("old_rows"));
        operation.first().unwrap();
        let refused = operation.next(IoResult::Values(vec![number(3), stored_state()]));
        let keyspace = "old_rows";
        assert_eq!(refused, Err(LayoutError::OldForm { keyspace }));
    }

    #[test]
    fn fresh_store_marked() {
        // No number and no node state: write the number, sync it, then start.
        let mut operation = CheckLayoutOperation::new(3);
        operation.first().unwrap();
        let row = (
            NODE_STATE_KEYSPACE,
            ByteView::from(LAYOUT_ROW),
            number(3).unwrap(),
        );
        assert_eq!(
            operation.next(IoResult::Values(vec![None, None])),
            Ok(Next::Call(IoCall::Write(vec![row])))
        );
        assert_eq!(operation.next(IoResult::Done), Ok(Next::Call(IoCall::Sync)));
        assert_eq!(
            operation.next(IoResult::Done),
            Ok(Next::Done(LayoutStart::Fresh))
        );
    }

    #[test]
    fn older_needs_migrate() {
        let refused = LayoutError::NeedsMigrate {
            stored: Some(2),
            expected: 3,
        };
        assert_eq!(checked(number(2), stored_state()), Err(refused.clone()));
        assert_eq!(checked(number(2), None), Err(refused.clone()));
        assert_eq!(
            refused.to_string(),
            "the database holds layout 2, this build expects 3"
        );
    }

    #[test]
    fn unmarked_needs_migrate() {
        // Every node from before layout numbers holds node state and no number.
        let refused = LayoutError::NeedsMigrate {
            stored: None,
            expected: 3,
        };
        assert_eq!(checked(None, stored_state()), Err(refused.clone()));
        assert_eq!(
            refused.to_string(),
            "the database holds layout none, this build expects 3"
        );
    }

    #[test]
    fn refuses_unidentified_rows() {
        // Rows with neither an identity nor a number are no node database, never a fresh one.
        let mut marking = CheckLayoutOperation::new(3).with_rows(true);
        marking.first().unwrap();
        assert_eq!(
            marking.next(IoResult::Values(vec![None, None])),
            Err(LayoutError::NoIdentity)
        );
        let mut read_only = CheckLayoutOperation::read_only(3).with_rows(true);
        read_only.first().unwrap();
        assert_eq!(
            read_only.next(IoResult::Values(vec![None, None])),
            Err(LayoutError::NoIdentity)
        );
        // With an identity or a number, the rows change nothing.
        let mut identified = CheckLayoutOperation::new(3).with_rows(true);
        identified.first().unwrap();
        assert_eq!(
            identified.next(IoResult::Values(vec![None, stored_state()])),
            Err(LayoutError::NeedsMigrate {
                stored: None,
                expected: 3,
            })
        );
        let mut marked = CheckLayoutOperation::new(3).with_rows(true);
        marked.first().unwrap();
        assert_eq!(
            marked.next(IoResult::Values(vec![number(3), None])),
            Ok(Next::Done(LayoutStart::Current))
        );
    }

    #[test]
    fn newer_needs_binary() {
        let refused = LayoutError::NeedsNewer {
            stored: 4,
            expected: 3,
        };
        assert_eq!(checked(number(4), stored_state()), Err(refused.clone()));
        assert_eq!(checked(number(4), None), Err(refused));
    }

    #[test]
    fn rejects_unreadable_number() {
        let short = Some(Value::from(vec![0, 3]));
        assert_eq!(
            checked(short, stored_state()),
            Err(LayoutError::Unreadable(UnreadableLayout { length: 2 }))
        );
        let long = Some(Value::from(vec![0, 0, 0, 0, 3]));
        assert_eq!(
            checked(long, None),
            Err(LayoutError::Unreadable(UnreadableLayout { length: 5 }))
        );
    }

    #[test]
    fn refuses_unfit_results() {
        let mut read = CheckLayoutOperation::new(3);
        read.first().unwrap();
        assert_eq!(
            read.next(IoResult::Done),
            Err(LayoutError::Io(IoError::Unexpected {
                expected: "IoResult::Values",
                got: "IoResult::Done",
            }))
        );
        let mut short = CheckLayoutOperation::new(3);
        short.first().unwrap();
        assert_eq!(
            short.next(IoResult::Values(vec![None])),
            Err(LayoutError::Io(IoError::Unexpected {
                expected: "IoResult::Values with two values",
                got: "IoResult::Values",
            }))
        );
        let mut written = CheckLayoutOperation::new(3);
        written.first().unwrap();
        written.next(IoResult::Values(vec![None, None])).unwrap();
        assert_eq!(
            written.next(IoResult::Values(vec![None])),
            Err(LayoutError::Io(IoError::Unexpected {
                expected: "IoResult::Done",
                got: "IoResult::Values",
            }))
        );
        let mut synced = CheckLayoutOperation::new(3);
        synced.first().unwrap();
        synced.next(IoResult::Values(vec![None, None])).unwrap();
        synced.next(IoResult::Done).unwrap();
        assert_eq!(
            synced.next(IoResult::Values(vec![None])),
            Err(LayoutError::Io(IoError::Unexpected {
                expected: "IoResult::Done",
                got: "IoResult::Values",
            }))
        );
    }

    #[test]
    fn read_only_check() {
        // A fresh store passes unmarked; every other decision is the marking check's.
        let mut fresh = CheckLayoutOperation::read_only(3);
        fresh.first().unwrap();
        assert_eq!(
            fresh.next(IoResult::Values(vec![None, None])),
            Ok(Next::Done(LayoutStart::Fresh))
        );
        let mut unmarked = CheckLayoutOperation::read_only(3);
        unmarked.first().unwrap();
        assert_eq!(
            unmarked.next(IoResult::Values(vec![None, stored_state()])),
            Err(LayoutError::NeedsMigrate {
                stored: None,
                expected: 3,
            })
        );
        let mut newer = CheckLayoutOperation::read_only(3);
        newer.first().unwrap();
        assert_eq!(
            newer.next(IoResult::Values(vec![number(4), None])),
            Err(LayoutError::NeedsNewer {
                stored: 4,
                expected: 3,
            })
        );
        let mut current = CheckLayoutOperation::read_only(3);
        current.first().unwrap();
        assert_eq!(
            current.next(IoResult::Values(vec![number(3), stored_state()])),
            Ok(Next::Done(LayoutStart::Current))
        );
    }

    #[test]
    fn refusals_are_expected() {
        let migrate = LayoutError::NeedsMigrate {
            stored: None,
            expected: 3,
        };
        let newer = LayoutError::NeedsNewer {
            stored: 4,
            expected: 3,
        };
        let unreadable = LayoutError::Unreadable(UnreadableLayout { length: 0 });
        assert!(CheckLayoutOperation::expected_error(&migrate));
        assert!(CheckLayoutOperation::expected_error(&newer));
        assert!(CheckLayoutOperation::expected_error(
            &LayoutError::NoIdentity
        ));
        assert!(!CheckLayoutOperation::expected_error(&unreadable));
        assert!(!CheckLayoutOperation::expected_error(&LayoutError::Io(
            IoError::Aborted
        )));
    }
}
