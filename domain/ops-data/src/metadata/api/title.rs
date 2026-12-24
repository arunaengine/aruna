//! Reads the title a document is listed under: its graph root's name, else its path.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use aruna_core::calls::{IoResult, Next};
use aruna_core::events::Event;
use aruna_core::metadata::{MetadataEffect, MetadataError, MetadataEvent};
use aruna_core::operation::Operation;
use aruna_core::structs::storage::metadata_registry::MetadataRegistryRecord;

use super::MetadataApiError;
use crate::metadata::visible_scope::checked_call;

/// The title of one document. A node without a graph store gives none; a graph that cannot
/// be described, or closed meanwhile, falls back to the document path, as an unnamed root does.
#[derive(Debug, PartialEq)]
pub struct DocumentTitleOperation {
    record: MetadataRegistryRecord,
}

impl DocumentTitleOperation {
    pub fn new(record: &MetadataRegistryRecord) -> Self {
        Self {
            record: record.clone(),
        }
    }

    fn path(&self) -> Option<String> {
        let path = &self.record.document_path;
        (!path.is_empty()).then(|| path.clone())
    }
}

impl Operation for DocumentTitleOperation {
    type Output = Option<String>;
    type Error = MetadataApiError;

    fn first(&mut self) -> Result<Next<Option<String>>, MetadataApiError> {
        let effect = MetadataEffect::DescribeTitle {
            graph_iri: self.record.graph_iri.clone(),
            document_path: self.record.document_path.clone(),
        };
        let records = std::slice::from_ref(&self.record);
        Ok(Next::Call(checked_call(effect, records)))
    }

    fn next(&mut self, result: IoResult) -> Result<Next<Option<String>>, MetadataApiError> {
        Ok(Next::Done(match result.event()? {
            Event::Metadata(MetadataEvent::DocumentTitle { title }) => title,
            Event::Metadata(MetadataEvent::Error {
                error: MetadataError::HandleMissing,
                ..
            }) => None,
            _ => self.path(),
        }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::metadata::visible_scope::call_tests::record;
    use aruna_core::calls::IoCall;

    fn title() -> DocumentTitleOperation {
        DocumentTitleOperation::new(&record(3))
    }

    fn answer(event: MetadataEvent) -> IoResult {
        IoResult::Event(Box::new(Event::Metadata(event)))
    }

    #[test]
    fn named_root_titles() {
        let mut title = title();
        assert!(matches!(title.first(), Ok(Next::Call(IoCall::Child(_)))));
        let named = answer(MetadataEvent::DocumentTitle {
            title: Some("Field notes".to_string()),
        });
        assert_eq!(
            title.next(named),
            Ok(Next::Done(Some("Field notes".to_string())))
        );
    }

    #[test]
    fn missing_store_untitled() {
        let missing = answer(MetadataEvent::Error {
            graph_iri: None,
            error: MetadataError::HandleMissing,
        });
        assert_eq!(title().next(missing), Ok(Next::Done(None)));
        let refused = answer(MetadataEvent::Error {
            graph_iri: None,
            error: MetadataError::GraphNotFound,
        });
        let path = Some("datasets/3".to_string());
        assert_eq!(title().next(refused), Ok(Next::Done(path)));
    }
}
