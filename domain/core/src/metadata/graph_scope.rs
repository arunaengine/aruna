//! Names the graphs one query or search may read: listed ones, or all whose record passes a check.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::sync::Arc;

use crate::structs::storage::metadata_registry::MetadataRegistryRecord;

/// The graphs one query or search reads.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum GraphScope {
    /// Exactly the graphs of these records; a query fails when one of them is missing.
    Listed(Vec<MetadataRegistryRecord>),
    /// Every graph whose stored registry record passes the check, asked for each graph the read
    /// touches. The answer is `ScopeMoved` when such a record changed its readers meanwhile.
    Checked(RecordCheck),
}

/// Decides whether a read may see the graph of a registry record.
#[derive(Clone)]
pub struct RecordCheck(Arc<dyn Fn(&MetadataRegistryRecord) -> bool + Send + Sync>);

impl RecordCheck {
    pub fn new(check: impl Fn(&MetadataRegistryRecord) -> bool + Send + Sync + 'static) -> Self {
        Self(Arc::new(check))
    }

    pub fn passes(&self, record: &MetadataRegistryRecord) -> bool {
        (self.0)(record)
    }
}

impl std::fmt::Debug for RecordCheck {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("RecordCheck")
    }
}

/// Only the same check is equal, as two closures cannot be compared.
impl PartialEq for RecordCheck {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.0, &other.0)
    }
}

impl Eq for RecordCheck {}
