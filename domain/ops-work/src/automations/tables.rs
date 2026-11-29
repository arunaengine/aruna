//! Refuses an automation whose stages write a table bucket: such a bucket changes through the
//! Iceberg catalog only, never through a run output or a copy.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::VecDeque;

use aruna_core::automation::record::Spec;
use aruna_core::calls::{IoCall, IoResult, Next};
use aruna_core::operation::Operation;
use aruna_core::structs::storage::table_bucket::TableBucket;
use aruna_ops_data::s3::bucket::table::{ReadTableError, ReadTableOperation};

use super::AutomationError;

/// Reads the table registration of every bucket a spec writes, one per turn.
#[derive(Debug, PartialEq)]
pub struct RefuseTablesOperation {
    buckets: VecDeque<String>,
    current: Option<String>,
}

impl RefuseTablesOperation {
    /// The check of `spec`'s written buckets; `None` when its stages write none.
    pub fn new(spec: &Spec) -> Option<Self> {
        let mut buckets = VecDeque::new();
        for bucket in spec.written_buckets() {
            if !buckets.iter().any(|known| known == bucket) {
                buckets.push_back(bucket.to_string());
            }
        }
        (!buckets.is_empty()).then_some(Self {
            buckets,
            current: None,
        })
    }

    fn read_next(&mut self) -> Result<Next<()>, AutomationError> {
        self.current = self.buckets.pop_front();
        Ok(match &self.current {
            Some(bucket) => Next::Call(IoCall::child(ReadTableOperation::new(bucket.clone()))),
            None => Next::Done(()),
        })
    }
}

impl Operation for RefuseTablesOperation {
    type Output = ();
    type Error = AutomationError;

    fn first(&mut self) -> Result<Next<()>, AutomationError> {
        self.read_next()
    }

    fn next(&mut self, result: IoResult) -> Result<Next<()>, AutomationError> {
        let bucket = self.current.take();
        let bucket =
            bucket.ok_or_else(|| AutomationError::Storage("a table check ran twice".into()))?;
        match result.child::<Option<TableBucket>, ReadTableError>()? {
            Ok(None) => self.read_next(),
            Ok(Some(_)) => Err(AutomationError::Conflict(format!(
                "{bucket} is a table bucket; its tables change through the Iceberg catalog"
            ))),
            Err(error) => Err(AutomationError::Storage(error.to_string())),
        }
    }

    fn expected_error(error: &AutomationError) -> bool {
        !matches!(error, AutomationError::Storage(_))
    }
}

#[cfg(test)]
mod tests {
    use aruna_core::automation::record::{Stage, StageKind, When};
    use aruna_core::calls::ChildOutcome;

    use super::*;

    fn answer(row: Option<TableBucket>) -> IoResult {
        IoResult::Child(ChildOutcome::new(Ok::<_, ReadTableError>(row)))
    }

    #[test]
    fn table_writes_refused() {
        // Each written bucket is read once; a plain one passes, a table bucket refuses.
        let mut spec = Spec::default();
        assert_eq!(RefuseTablesOperation::new(&spec), None);
        for bucket in ["plain", "lake", "plain"] {
            let kind = StageKind::Copy {
                from_stage: "run".to_string(),
                file: None,
                dest_bucket: bucket.to_string(),
                dest_template: "{name}".to_string(),
                allow_downgrade: false,
            };
            spec.stages.push(Stage {
                name: format!("copy-{}", spec.stages.len()),
                needs: None,
                when: When::default(),
                kind,
            });
        }
        let mut check = RefuseTablesOperation::new(&spec).unwrap();
        let read = |bucket: &str| IoCall::child(ReadTableOperation::new(bucket));
        assert_eq!(check.first(), Ok(Next::Call(read("plain"))));
        assert_eq!(check.next(answer(None)), Ok(Next::Call(read("lake"))));
        let table = TableBucket {
            incarnation: 1,
            created_at_ms: 0,
            created_by: aruna_core::user::id::UserId::local(
                ulid::Ulid::nil(),
                aruna_core::structs::identity::realm::RealmId::from_bytes([1; 32]),
            ),
        };
        assert!(matches!(
            check.next(answer(Some(table))),
            Err(AutomationError::Conflict(_))
        ));
    }
}
