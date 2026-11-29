//! Builds the next snapshot of a table from data files a job stored in it: an append, or a
//! compaction that replaces files while its base still holds. Manifests are written in memory.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::{BTreeSet, HashMap};
use std::str::FromStr;
use std::sync::Arc;

use aruna_core::query::{CommitFile, IcebergInput, ManifestBytes, QueryError, QueryOutput};
use datafusion::parquet::arrow::ParquetRecordBatchStreamBuilder;
use datafusion::parquet::arrow::async_reader::ParquetObjectReader;
use datafusion::parquet::errors::ParquetError;
use iceberg::arrow::arrow_schema_to_schema;
use iceberg::io::FileIO;
use iceberg::spec::{
    DataFile, FormatVersion, ManifestContentType, ManifestFile, ManifestListWriter,
    ManifestWriterBuilder, Operation, Schema, Snapshot, SnapshotReference, SnapshotRetention,
    Summary, TableMetadata,
};
use iceberg::table::Table;
use iceberg::{MetadataLocation, TableUpdate};
use object_store::ObjectStore;
use object_store::path::Path;
use uuid::Uuid;

use crate::catalog::{encoded, open_table, read_error, store_outage};
use crate::data_file::parquet_data_file;

fn refused(error: impl std::fmt::Display) -> QueryError {
    QueryError::Refused(error.to_string())
}

fn broken(error: impl std::fmt::Display) -> QueryError {
    QueryError::Failed(error.to_string())
}

fn conflict(reason: &str) -> QueryError {
    QueryError::Conflict(reason.to_string())
}

/// The next snapshot of `input`'s table: `files`, stored in its bucket with their sizes, are
/// appended, or with `base` they replace `replaced` as a compaction.
pub async fn finish_commit(
    store: Arc<dyn ObjectStore>,
    input: &IcebergInput,
    files: &[CommitFile],
    (base, replaced): (Option<i64>, &[String]),
) -> Result<QueryOutput, QueryError> {
    let table = open_table(store.clone(), input).await?;
    let metadata = table.metadata();
    if metadata.format_version() != FormatVersion::V2 {
        return Err(refused("table jobs commit to format version 2 tables"));
    }
    if !metadata.default_partition_spec().is_unpartitioned() {
        return Err(refused("table jobs commit to unpartitioned tables"));
    }
    let schema = metadata.current_schema().clone();
    let mut added = Vec::with_capacity(files.len());
    for file in files {
        let found = data_file(&store, input, (&file.location, file.bytes), &schema);
        added.push(found.await?);
    }
    let io = FileIO::new_with_memory();
    let snapshot_id = (Uuid::new_v4().as_u64_pair().0 & i64::MAX as u64) as i64;
    let root = format!("{}/metadata", metadata.location());
    let old: BTreeSet<String> = current_manifests(&table)
        .await?
        .into_iter()
        .map(|manifest| manifest.manifest_path)
        .collect();
    let mut manifests = match base {
        Some(base) => replace(&table, base, replaced, (&io, &root, snapshot_id)).await?,
        None => current_manifests(&table).await?,
    };
    let sequence = metadata.next_sequence_number();
    let path = format!("{root}/{}-m0.avro", Uuid::new_v4());
    let output = io.new_output(&path).map_err(broken)?;
    let spec = metadata.default_partition_spec().as_ref().clone();
    let mut writer =
        ManifestWriterBuilder::new(output, Some(snapshot_id), schema, spec).build_v2_data();
    for file in added {
        writer.add_file(file, sequence).map_err(broken)?;
    }
    manifests.insert(0, writer.write_manifest_file().await.map_err(broken)?);
    let operation = match base {
        Some(_) => Operation::Replace,
        None => Operation::Append,
    };
    let list = format!("{root}/snap-{snapshot_id}-{}.avro", Uuid::new_v4());
    let mut paths = vec![list.clone()];
    let new = manifests.iter().filter(|m| !old.contains(&m.manifest_path));
    paths.extend(new.map(|manifest| manifest.manifest_path.clone()));
    let at = (input.metadata_location.as_str(), list.as_str());
    let next = snapshot_metadata(metadata, (snapshot_id, operation), at, &io, manifests);
    let next = next.await?;
    let location = MetadataLocation::from_str(&input.metadata_location).map_err(broken)?;
    let file = location.with_next_version().to_string();
    let QueryOutput::Metadata { location, json } = encoded(&next, file, metadata.location())?
    else {
        return Err(broken("the metadata was not encoded"));
    };
    let mut written = Vec::with_capacity(paths.len());
    for path in paths {
        let bytes = io.new_input(&path).map_err(broken)?.read().await;
        let bytes = bytes.map_err(broken)?.to_vec();
        written.push(ManifestBytes {
            location: path,
            bytes,
        });
    }
    Ok(QueryOutput::Committed {
        location,
        json,
        snapshot_id,
        manifests: written,
    })
}

/// The data file entry of `location`, refused unless its columns carry field ids of `schema`
/// with the same types and cover every required field.
async fn data_file(
    store: &Arc<dyn ObjectStore>,
    input: &IcebergInput,
    (location, size): (&str, u64),
    schema: &Schema,
) -> Result<DataFile, QueryError> {
    let prefix = format!("s3://{}/", input.bucket);
    let key = location.strip_prefix(&prefix);
    let key = key.ok_or_else(|| refused(format!("{location} is outside the table bucket")))?;
    let reader = ParquetObjectReader::new(store.clone(), Path::from(key)).with_file_size(size);
    let builder = ParquetRecordBatchStreamBuilder::new(reader).await;
    let builder = builder.map_err(|error| footer_error(location, error))?;
    let found = arrow_schema_to_schema(builder.schema().as_ref());
    let found = found.map_err(|error| refused(format!("{location} lacks field ids: {error}")))?;
    for field in found.as_struct().fields() {
        let expected = schema.field_by_id(field.id);
        if expected.is_none_or(|expected| expected.field_type != field.field_type) {
            return Err(refused(format!(
                "{location}: column {} does not fit",
                field.name
            )));
        }
    }
    let required = schema.as_struct().fields().iter().filter(|f| f.required);
    if let Some(missing) = required
        .into_iter()
        .find(|f| found.field_by_id(f.id).is_none())
    {
        return Err(refused(format!("{location} lacks column {}", missing.name)));
    }
    parquet_data_file(location, size, builder.metadata(), schema)
}

/// A footer the store could not serve may come next time; a missing file or a footer that does
/// not parse never does.
fn footer_error(location: &str, error: ParquetError) -> QueryError {
    match &error {
        ParquetError::External(source) if store_outage(source.as_ref()) => {
            QueryError::Unavailable(format!("{location}: {error}"))
        }
        _ => refused(format!("{location}: {error}")),
    }
}

/// Every manifest of the current snapshot, as it is.
async fn current_manifests(table: &Table) -> Result<Vec<ManifestFile>, QueryError> {
    let Some(snapshot) = table.metadata().current_snapshot() else {
        return Ok(Vec::new());
    };
    let list = table.manifest_list_reader(snapshot).load().await;
    Ok(list.map_err(read_error)?.entries().to_vec())
}

/// The current manifests with `replaced` marked deleted. A base that moved still holds while
/// every replaced file is live and no delete file was added after it.
async fn replace(
    table: &Table,
    base: i64,
    replaced: &[String],
    (io, root, snapshot_id): (&FileIO, &str, i64),
) -> Result<Vec<ManifestFile>, QueryError> {
    let metadata = table.metadata();
    let base_sequence = metadata.snapshot_by_id(base).map(|s| s.sequence_number());
    let base_sequence = base_sequence.ok_or_else(|| conflict("the compaction base is gone"))?;
    let moved = metadata.current_snapshot_id() != Some(base);
    let mut remaining: BTreeSet<&str> = replaced.iter().map(String::as_str).collect();
    let mut manifests = Vec::new();
    for manifest in current_manifests(table).await? {
        let read = table
            .manifest_reader()
            .read(&manifest)
            .await
            .map_err(read_error)?;
        let live = read.entries().iter().filter(|entry| entry.is_alive());
        let deletes = manifest.content == ManifestContentType::Deletes;
        if moved
            && deletes
            && live
                .clone()
                .any(|e| e.sequence_number() > Some(base_sequence))
        {
            return Err(conflict(
                "a delete file was added after the compaction base",
            ));
        }
        if deletes || !live.clone().any(|e| remaining.contains(e.file_path())) {
            manifests.push(manifest);
            continue;
        }
        let path = format!("{root}/{}-m{}.avro", Uuid::new_v4(), manifests.len() + 1);
        let output = io.new_output(&path).map_err(broken)?;
        let schema = metadata.current_schema().clone();
        let spec = metadata.default_partition_spec().as_ref().clone();
        let builder = ManifestWriterBuilder::new(output, Some(snapshot_id), schema, spec);
        let mut writer = builder.build_v2_data();
        for entry in live {
            let file = entry.data_file().clone();
            let sequence = entry.sequence_number().unwrap_or_default();
            let file_sequence = entry.file_sequence_number;
            match remaining.remove(entry.file_path()) {
                true => writer.add_delete_file(file, sequence, file_sequence),
                false => {
                    let added_by = entry.snapshot_id().unwrap_or_default();
                    writer.add_existing_file(file, added_by, sequence, file_sequence)
                }
            }
            .map_err(broken)?;
        }
        manifests.push(writer.write_manifest_file().await.map_err(broken)?);
    }
    match remaining.is_empty() {
        true => Ok(manifests),
        false => Err(conflict(
            "a replaced data file was removed after the compaction base",
        )),
    }
}

/// The metadata after `current`, with a snapshot of `manifests` written as the list at `list`.
async fn snapshot_metadata(
    metadata: &TableMetadata,
    (snapshot_id, operation): (i64, Operation),
    (current, list): (&str, &str),
    io: &FileIO,
    manifests: Vec<ManifestFile>,
) -> Result<TableMetadata, QueryError> {
    let parent = metadata.current_snapshot_id();
    let sequence = metadata.next_sequence_number();
    let writer = io.new_output(list).map_err(broken)?.writer().await;
    let mut writer = ManifestListWriter::v2(writer.map_err(broken)?, snapshot_id, parent, sequence);
    writer
        .add_manifests(manifests.into_iter())
        .map_err(broken)?;
    writer.close().await.map_err(broken)?;
    let now = (std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH))
        .map_or(0, |since| since.as_millis() as i64);
    let summary = Summary {
        operation,
        additional_properties: HashMap::new(),
    };
    let snapshot = Snapshot::builder()
        .with_snapshot_id(snapshot_id)
        .with_parent_snapshot_id(parent)
        .with_sequence_number(sequence)
        .with_timestamp_ms(now.max(metadata.last_updated_ms() + 1))
        .with_manifest_list(list.to_string())
        .with_summary(summary)
        .with_schema_id(metadata.current_schema_id())
        .build();
    let reference =
        SnapshotReference::new(snapshot_id, SnapshotRetention::branch(None, None, None));
    let updates = [
        TableUpdate::AddSnapshot { snapshot },
        TableUpdate::SetSnapshotRef {
            ref_name: "main".to_string(),
            reference,
        },
    ];
    let mut builder = metadata.clone().into_builder(Some(current.to_string()));
    for update in updates {
        builder = update.apply(builder).map_err(broken)?;
    }
    Ok(builder.build().map_err(broken)?.metadata)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn footers_keep_kind() {
        // A footer read the store failed retries; a missing file or a broken footer refuses.
        let outage = object_store::Error::Generic {
            store: "bucket",
            source: "connection reset".into(),
        };
        let error = ParquetError::External(Box::new(outage));
        assert!(matches!(
            footer_error("a", error),
            QueryError::Unavailable(_)
        ));
        let missing = object_store::Error::NotFound {
            path: "data/a.parquet".into(),
            source: "gone".into(),
        };
        let error = ParquetError::External(Box::new(missing));
        assert!(matches!(footer_error("a", error), QueryError::Refused(_)));
        let denied = object_store::Error::PermissionDenied {
            path: "data/a.parquet".into(),
            source: "a policy denies it".into(),
        };
        let error = ParquetError::External(Box::new(denied));
        assert!(matches!(footer_error("a", error), QueryError::Refused(_)));
        let broken = ParquetError::General("bad magic".into());
        assert!(matches!(footer_error("a", broken), QueryError::Refused(_)));
    }
}
