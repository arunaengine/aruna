//! Refuses an automation whose stages write a table bucket, which changes through the Iceberg
//! catalog only, or whose run results go to a bucket that this node does not hold.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::VecDeque;

use aruna_core::automation::record::{Spec, StageKind};
use aruna_core::bucket_read::{GetBucketError, GetBucketOperation};
use aruna_core::calls::{IoCall, IoResult, Next};
use aruna_core::operation::Operation;
use aruna_core::structs::storage::blob::BucketInfo;
use aruna_core::structs::storage::table_bucket::TableBucket;
use aruna_ops_data::s3::bucket::table::{ReadTableError, ReadTableOperation};

use super::AutomationError;

/// Reads the table registration of every bucket a spec writes, one per turn. A results bucket is
/// looked up first, as a run starts on the automation's node and only writes to buckets there.
#[derive(Debug, PartialEq)]
pub struct RefuseTablesOperation {
    buckets: VecDeque<String>,
    results: Vec<String>,
    current: Option<String>,
    held: bool,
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
        let results = spec.stages.iter().filter_map(|stage| match &stage.kind {
            StageKind::Run { output_bucket, .. } => output_bucket.clone(),
            _ => None,
        });
        (!buckets.is_empty()).then_some(Self {
            buckets,
            results: results.collect(),
            current: None,
            held: false,
        })
    }

    fn read_next(&mut self) -> Result<Next<()>, AutomationError> {
        self.current = self.buckets.pop_front();
        self.held = (self.current.as_ref()).is_some_and(|bucket| !self.results.contains(bucket));
        Ok(match &self.current {
            Some(bucket) if self.held => {
                Next::Call(IoCall::child(ReadTableOperation::new(bucket.clone())))
            }
            Some(bucket) => Next::Call(IoCall::child(GetBucketOperation::new(bucket.clone()))),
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
        if !self.held {
            return match result.child::<BucketInfo, GetBucketError>()? {
                Ok(_) => {
                    self.held = true;
                    self.current = Some(bucket.clone());
                    Ok(Next::Call(IoCall::child(ReadTableOperation::new(bucket))))
                }
                Err(GetBucketError::NotFound) => Err(AutomationError::Invalid(format!(
                    "the results bucket {bucket} is not on this node; choose a bucket of this \
                     node, or save the automation on the node that holds {bucket}"
                ))),
                Err(error) => Err(AutomationError::Storage(error.to_string())),
            };
        }
        match result.child::<Option<TableBucket>, ReadTableError>()? {
            Ok(None) => self.read_next(),
            Ok(Some(_)) => Err(AutomationError::Conflict(format!(
                "{bucket} is a table bucket; its tables change through the Iceberg catalog"
            ))),
            Err(error) => Err(AutomationError::Storage(error.to_string())),
        }
    }

    fn expected_error(error: &AutomationError) -> bool {
        error.is_expected()
    }
}

#[cfg(test)]
mod tests {
    use aruna_core::automation::record::{Stage, When};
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

    #[test]
    fn foreign_results_refused() {
        // Every start would fail on a results bucket that another node holds.
        let kind = StageKind::Run {
            workflow_id: ulid::Ulid::nil(),
            version: 1,
            values_json: "{}".to_string(),
            inputs_json: None,
            output_bucket: Some("runs-3".to_string()),
            output_prefix: None,
            placement_site: None,
            secrets: Default::default(),
            provenance_crate: false,
        };
        let mut spec = Spec::default();
        spec.stages.push(Stage {
            name: "count".to_string(),
            needs: None,
            when: When::default(),
            kind,
        });
        let mut check = RefuseTablesOperation::new(&spec).unwrap();
        let read = GetBucketOperation::new("runs-3".to_string());
        assert_eq!(check.first(), Ok(Next::Call(IoCall::child(read))));
        let missing = Err::<BucketInfo, _>(GetBucketError::NotFound);
        let refused = check.next(IoResult::Child(ChildOutcome::new(missing)));
        assert!(
            matches!(&refused, Err(AutomationError::Invalid(reason)) if reason.contains("runs-3")),
            "{refused:?}"
        );
    }
}
