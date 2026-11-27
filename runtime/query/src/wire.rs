//! Carries planned Iceberg scan tasks between processes: the four task fields Iceberg 0.11 does
//! not serialize travel beside the task in their own JSON forms.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::sync::Arc;

use aruna_core::query::QueryError;
use iceberg::scan::FileScanTask;
use iceberg::spec::{Literal, NameMapping, PartitionSpec, Struct, StructType, Type};
use serde::{Deserialize, Serialize};

/// A scan task on the wire, the partition values as a literal of the spec's partition type.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct WireTask {
    task: FileScanTask,
    partition: Option<serde_json::Value>,
    partition_spec: Option<PartitionSpec>,
    name_mapping: Option<NameMapping>,
    unified_partition_type: Option<StructType>,
}

fn broken(error: impl std::fmt::Display) -> QueryError {
    QueryError::Failed(format!("a scan task could not cross the process: {error}"))
}

fn partition_type(task: &FileScanTask, spec: &PartitionSpec) -> Result<Type, QueryError> {
    let partition = spec.partition_type(task.schema()).map_err(broken)?;
    Ok(Type::Struct(partition))
}

/// `task` with its four unserialized fields replaced.
fn with_fields(
    task: &FileScanTask,
    partition: Option<Struct>,
    spec: Option<Arc<PartitionSpec>>,
    (mapping, unified): (Option<Arc<NameMapping>>, Option<Arc<StructType>>),
) -> Result<FileScanTask, QueryError> {
    let builder = FileScanTask::builder().with_file_size_in_bytes(task.file_size_in_bytes());
    let builder = builder.with_start(task.start()).with_length(task.length());
    let builder = builder.with_record_count(task.record_count());
    let builder = builder.with_first_row_id(task.first_row_id());
    let builder = builder.with_data_sequence_number(task.data_sequence_number());
    let builder = builder.with_data_file_path(task.data_file_path().to_string());
    let builder = builder.with_data_file_format(task.data_file_format());
    let builder = builder.with_schema(task.schema_ref());
    let builder = builder.with_project_field_ids(task.project_field_ids().to_vec());
    let builder = builder.with_predicate(task.predicate().cloned());
    let builder = builder.with_deletes(task.deletes().to_vec());
    let builder = builder.with_partition(partition).with_partition_spec(spec);
    let builder = builder.with_name_mapping(mapping);
    let builder = builder.with_unified_partition_type(unified);
    let builder = builder.with_case_sensitive(task.case_sensitive());
    let builder = builder.with_key_metadata(task.key_metadata().map(Box::from));
    builder.build().map_err(broken)
}

impl WireTask {
    pub fn from_task(task: &FileScanTask) -> Result<Self, QueryError> {
        let spec = task.partition_spec();
        let partition = match task.partition().zip(spec) {
            Some((values, spec)) => {
                let literal = Literal::Struct(values.clone());
                let json = literal.try_into_json(&partition_type(task, spec)?);
                Some(json.map_err(broken)?)
            }
            None => None,
        };
        Ok(Self {
            task: with_fields(task, None, None, (None, None))?,
            partition,
            partition_spec: spec.map(|spec| spec.as_ref().clone()),
            name_mapping: task.name_mapping().map(|mapping| mapping.as_ref().clone()),
            unified_partition_type: task.unified_partition_type().map(|ty| ty.as_ref().clone()),
        })
    }

    /// The task as planned, every location it names unchanged.
    pub fn into_task(self) -> Result<FileScanTask, QueryError> {
        let spec = self.partition_spec.map(Arc::new);
        let partition = match self.partition.zip(spec.as_ref()) {
            Some((json, spec)) => {
                let literal = Literal::try_from_json(json, &partition_type(&self.task, spec)?);
                match literal.map_err(broken)? {
                    Some(Literal::Struct(values)) => Some(values),
                    _ => return Err(broken("the partition values are no struct")),
                }
            }
            None => None,
        };
        let mapping = self.name_mapping.map(Arc::new);
        let unified = self.unified_partition_type.map(Arc::new);
        with_fields(&self.task, partition, spec, (mapping, unified))
    }

    /// Every location the task reads: its data file and each delete file.
    pub fn locations(&self) -> Vec<String> {
        let deletes = self
            .task
            .deletes()
            .iter()
            .map(|delete| delete.file_path.clone());
        std::iter::once(self.task.data_file_path().to_string())
            .chain(deletes)
            .collect()
    }
}
