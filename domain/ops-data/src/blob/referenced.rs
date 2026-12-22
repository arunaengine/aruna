//! Names the node backends that stored files use, read from the usage and provider bucket rows.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::BTreeSet;

use aruna_core::calls::{IoCall, IoError, IoResult, Next};
use aruna_core::keyspaces::{BUCKET_STATS_DB, USAGE_STATS_KEYSPACE};
use aruna_core::operation::Operation;
use aruna_core::rows::PrefixPages;
use aruna_core::structs::storage::blob::BackendRef;
use aruna_core::structs::storage::usage::{USAGE_BACKEND_PREFIX, UsageCounters};
use aruna_core::types::Key;

const PAGE_LIMIT: usize = 256;

/// Outputs the names of the node backends that hold stored bytes. It takes the union of both
/// sources: usage rows skip staged and hidden files and are incomplete during a rebuild.
#[derive(Debug, PartialEq)]
pub struct ReferencedBackendsOperation {
    usage: PrefixPages,
    names: BTreeSet<String>,
    in_buckets: bool,
}

type Turn = Result<Next<BTreeSet<String>>, IoError>;

impl Operation for ReferencedBackendsOperation {
    type Output = BTreeSet<String>;
    type Error = IoError;

    fn first(&mut self) -> Turn {
        Ok(Next::Call(self.usage.call()))
    }

    fn next(&mut self, result: IoResult) -> Turn {
        if self.in_buckets {
            return self.buckets_read(result);
        }
        for (key, value) in self.usage.take(result)? {
            let stored = UsageCounters::from_bytes(&value).is_ok_and(|row| row.stored_bytes > 0);
            self.names.extend(usage_name(&key).filter(|_| stored));
        }
        if !self.usage.done() {
            return Ok(Next::Call(self.usage.call()));
        }
        self.in_buckets = true;
        Ok(Next::Call(bucket_page(None)))
    }
}

impl Default for ReferencedBackendsOperation {
    fn default() -> Self {
        Self::new()
    }
}

impl ReferencedBackendsOperation {
    pub fn new() -> Self {
        let prefix = [USAGE_BACKEND_PREFIX.as_bytes(), &node_prefix()].concat();
        Self {
            usage: PrefixPages::new(USAGE_STATS_KEYSPACE, prefix, PAGE_LIMIT),
            names: BTreeSet::new(),
            in_buckets: false,
        }
    }

    /// Takes one page of provider buckets; the rest of a backend already found is skipped.
    fn buckets_read(&mut self, result: IoResult) -> Turn {
        let (rows, next) = result.page()?;
        for (key, value) in &rows {
            let used = value.iter().any(|byte| *byte != 0);
            self.names.extend(bucket_name(key).filter(|_| used));
        }
        let Some(next) = next else {
            return Ok(Next::Done(std::mem::take(&mut self.names)));
        };
        let found = bucket_name(&next).filter(|name| self.names.contains(name));
        let after = found.map_or(next, |name| last_bucket(&name));
        Ok(Next::Call(bucket_page(Some(after))))
    }
}

fn node_prefix() -> Vec<u8> {
    BackendRef::Node(String::new()).key_bytes()
}

fn node_name(key: &[u8]) -> Option<String> {
    match BackendRef::from_key_bytes(key).ok()? {
        BackendRef::Node(name) => Some(name),
        BackendRef::Group(_) => None,
    }
}

/// The backend of a usage row, whose key ends in `/` and a two digit shard.
fn usage_name(key: &[u8]) -> Option<String> {
    let backend = key.strip_prefix(USAGE_BACKEND_PREFIX.as_bytes())?;
    node_name(backend.get(..backend.len().checked_sub(3)?)?)
}

/// The backend of a provider bucket row: the backend key, a NUL, then the bucket name. Its value
/// is the number of objects in the bucket.
fn bucket_name(key: &[u8]) -> Option<String> {
    node_name(key.split(|byte| *byte == 0).next()?)
}

/// A key behind every bucket of `name`, because no bucket name holds the byte 0xff.
fn last_bucket(name: &str) -> Key {
    let mut key = BackendRef::Node(name.to_string()).key_bytes();
    key.extend([0, 0xff]);
    key.into()
}

fn bucket_page(after: Option<Key>) -> IoCall {
    IoCall::Page {
        space: BUCKET_STATS_DB,
        prefix: node_prefix().into(),
        after,
        limit: PAGE_LIMIT,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use aruna_core::structs::storage::usage::usage_backend_key;
    use aruna_core::types::Value;
    use ulid::Ulid;

    fn node(name: &str) -> BackendRef {
        BackendRef::Node(name.to_string())
    }

    fn usage(backend: BackendRef, stored_bytes: u64) -> (Key, Value) {
        let row = UsageCounters {
            stored_bytes,
            ..UsageCounters::default()
        };
        let key = usage_backend_key(&backend, 7);
        (key.into(), row.to_bytes().unwrap().into())
    }

    fn bucket(name: &str, bucket: &str, load: u64) -> (Key, Value) {
        let mut key = node(name).key_bytes();
        key.push(0);
        key.extend(bucket.as_bytes());
        (key.into(), load.to_le_bytes().to_vec().into())
    }

    // Both sources count, empty rows of either do not, and group storages are never named.
    #[test]
    fn unions_both_sources() {
        let mut operation = ReferencedBackendsOperation::new();
        let Ok(Next::Call(IoCall::Page { space, prefix, .. })) = operation.first() else {
            panic!("expected the usage page");
        };
        assert_eq!(space, USAGE_STATS_KEYSPACE);
        let group = usage(BackendRef::Group(Ulid::from_bytes([1; 16])), 5);
        assert!(!group.0.starts_with(&prefix));
        let rows = vec![usage(node("default"), 9), usage(node("emptied"), 0), group];
        let turn = operation.next(IoResult::Page { rows, next: None });
        assert!(matches!(
            turn,
            Ok(Next::Call(IoCall::Page { space, after: None, .. })) if space == BUCKET_STATS_DB
        ));
        let rows = vec![bucket("staged", "a", 1), bucket("unused", "b", 0)];
        let done = operation.next(IoResult::Page { rows, next: None });
        let names = ["default", "staged"].map(str::to_string);
        assert_eq!(done, Ok(Next::Done(BTreeSet::from(names))));
    }

    // A backend with many buckets costs one page: the next page starts behind all of them.
    #[test]
    fn skips_found_backend() {
        let mut operation = ReferencedBackendsOperation::new();
        operation.first().unwrap();
        let empty = IoResult::Page {
            rows: Vec::new(),
            next: None,
        };
        operation.next(empty).unwrap();
        let used = bucket("hot", "b", 3);
        let next = Some(used.0.clone());
        let turn = operation.next(IoResult::Page {
            rows: vec![used],
            next,
        });
        let Ok(Next::Call(IoCall::Page { after, .. })) = turn else {
            panic!("expected the next page, got {turn:?}");
        };
        let after = after.unwrap();
        assert!(after > bucket("hot", "zzz", 1).0);
        assert!(after < bucket("hot-2", "a", 1).0);

        // An empty bucket proves nothing, so the page after it goes on inside the backend.
        let unused = bucket("tape", "a", 0);
        let next = Some(unused.0.clone());
        let turn = operation.next(IoResult::Page {
            rows: vec![unused.clone()],
            next,
        });
        let Ok(Next::Call(IoCall::Page { after, .. })) = turn else {
            panic!("expected the next page, got {turn:?}");
        };
        assert_eq!(after, Some(unused.0));
    }
}
