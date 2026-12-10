//! Plans an `aruna query-job` on the admitting node: every object it reads becomes one staged
//! input, Iceberg tables by the files their snapshot reaches, a compaction by its scan tasks.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::{BTreeSet, HashMap};
use std::sync::Arc;

use aruna_core::id::NodeId;
use aruna_core::query::{IcebergInput, InputTable, JobPlan, PlannedInput, QueryError, QueryOutput};
use futures::TryStreamExt;
use object_store::ObjectStore;

use crate::catalog::{check_job_target, open_table, read_error, table_files};
use crate::job::{JOB_PROTOCOL, JobSource, JobSpec, JobTable, JobTask, StagedInput};
use crate::wire::WireTask;

/// The store of one bucket the worker may read.
pub type Stores<'a> = &'a dyn Fn(&str) -> Result<Arc<dyn ObjectStore>, QueryError>;

/// The planned job of `plan`, reading each bucket through `stores`.
pub async fn plan_job(
    stores: Stores<'_>,
    node_id: NodeId,
    plan: &JobPlan,
) -> Result<QueryOutput, QueryError> {
    let mut planner = Planner {
        node_id,
        staged: Vec::new(),
        planned: Vec::new(),
    };
    let (mut base_snapshot_id, mut replaced) = (None, Vec::new());
    let task = match plan {
        JobPlan::Sql { sql, tables } => {
            let mut planned = Vec::with_capacity(tables.len());
            for table in tables {
                planned.push(planner.table(stores, table).await?);
            }
            JobTask::Sql {
                sql: sql.clone(),
                tables: planned,
            }
        }
        JobPlan::Ingest {
            source,
            target,
            sort_by,
            lookup,
            target_bytes,
        } => {
            let table = open_table(stores(&target.bucket)?, target).await?;
            check_job_target(table.metadata())?;
            let schema = table.metadata().current_schema();
            let named = sort_by.iter().chain(lookup);
            if let Some(missing) = named
                .into_iter()
                .find(|c| schema.field_by_name(c).is_none())
            {
                return Err(refused(format!("the table has no column {missing}")));
            }
            JobTask::Ingest {
                source: planner.table(stores, source).await?,
                sort_by: sort_by.clone(),
                lookup: lookup.clone(),
                target_bytes: *target_bytes,
                schema: Some(serde_json::to_string(schema.as_ref()).map_err(broken)?),
            }
        }
        JobPlan::Compact {
            table,
            target_bytes,
        } => {
            let (tasks, files, base, data) = scan_plan(stores, table, &mut planner).await?;
            (base_snapshot_id, replaced) = (Some(base), data);
            JobTask::Compact {
                tasks,
                files,
                target_bytes: *target_bytes,
            }
        }
    };
    let spec = JobSpec {
        protocol: JOB_PROTOCOL,
        inputs: planner.staged,
        task,
    };
    Ok(QueryOutput::Planned {
        spec: serde_json::to_string(&spec).map_err(broken)?,
        inputs: planner.planned,
        base_snapshot_id,
        replaced,
    })
}

/// The inputs a job stages, in index order.
struct Planner {
    node_id: NodeId,
    staged: Vec<StagedInput>,
    planned: Vec<PlannedInput>,
}

impl Planner {
    fn add(&mut self, (bucket, key): (&str, &str), version_id: Option<String>) -> usize {
        let index = self.staged.len();
        self.staged.push(StagedInput {
            index,
            source_node_id: self.node_id,
            bucket: bucket.to_string(),
            key: key.to_string(),
            version_id: version_id.clone(),
        });
        self.planned.push(PlannedInput {
            index,
            bucket: bucket.to_string(),
            key: key.to_string(),
            version_id,
        });
        index
    }

    /// The input of an `s3://<bucket>/<key>` location of a table.
    fn location(&mut self, location: &str) -> Result<usize, QueryError> {
        let rest = location.strip_prefix("s3://");
        let parts = rest.and_then(|rest| rest.split_once('/'));
        let (bucket, key) =
            parts.ok_or_else(|| refused(format!("{location} is no S3 location")))?;
        Ok(self.add((bucket, key), None))
    }

    async fn table(
        &mut self,
        stores: Stores<'_>,
        table: &InputTable,
    ) -> Result<JobTable, QueryError> {
        let source = match &table.iceberg {
            Some(input) => {
                let reached = table_files(stores(&input.bucket)?, input, false).await?;
                let QueryOutput::Files { files } = reached else {
                    return Err(broken("the table files were not listed"));
                };
                let mut indexes = HashMap::with_capacity(files.len());
                for file in files {
                    let index = self.location(&file)?;
                    indexes.insert(file, index);
                }
                JobSource::Iceberg {
                    metadata_location: input.metadata_location.clone(),
                    snapshot_id: input.snapshot_id,
                    files: indexes,
                }
            }
            None => {
                let first = table.files.first();
                let first = first.ok_or_else(|| refused("a table names no file"))?;
                let shape = (first.format, first.compression);
                let mut indexes = Vec::with_capacity(table.files.len());
                for file in &table.files {
                    if (file.format, file.compression) != shape {
                        return Err(refused(
                            "the files of one table must share a format and compression",
                        ));
                    }
                    let object = (file.bucket.as_str(), file.key.as_str());
                    indexes.push(self.add(object, file.version_id.clone()));
                }
                JobSource::Files {
                    indexes,
                    format: shape.0,
                    compression: shape.1,
                }
            }
        };
        Ok(JobTable {
            alias: table.alias.clone(),
            source,
        })
    }
}

fn refused(reason: impl Into<String>) -> QueryError {
    QueryError::Refused(reason.into())
}

fn broken(error: impl std::fmt::Display) -> QueryError {
    QueryError::Failed(error.to_string())
}

type ScanPlan = (Vec<WireTask>, HashMap<String, usize>, i64, Vec<String>);

/// The scan tasks of the table's current snapshot, the input of every file they read, the
/// snapshot, and the data files the compaction replaces.
async fn scan_plan(
    stores: Stores<'_>,
    input: &IcebergInput,
    planner: &mut Planner,
) -> Result<ScanPlan, QueryError> {
    let table = open_table(stores(&input.bucket)?, input).await?;
    check_job_target(table.metadata())?;
    let base = table.metadata().current_snapshot_id();
    let base = base.ok_or_else(|| refused("the table has no snapshot to compact"))?;
    let scan = table.scan().snapshot_id(base).build().map_err(broken)?;
    let tasks = scan
        .plan_files()
        .await
        .map_err(read_error)?
        .try_collect()
        .await;
    let tasks: Vec<_> = tasks.map_err(read_error)?;
    if tasks.is_empty() {
        return Err(refused("the table has no data files to compact"));
    }
    let mut files = HashMap::new();
    let mut data = BTreeSet::new();
    let mut wires = Vec::with_capacity(tasks.len());
    for task in &tasks {
        let wire = WireTask::from_task(task)?;
        for location in wire.locations() {
            if let std::collections::hash_map::Entry::Vacant(entry) = files.entry(location) {
                let index = planner.location(entry.key())?;
                entry.insert(index);
            }
        }
        data.insert(task.data_file_path().to_string());
        wires.push(wire);
    }
    Ok((wires, files, base, data.into_iter().collect()))
}
