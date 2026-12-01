//! The contract between the API, which admits SQL and file inspection, and the query workers
//! that run them outside the node process over a loopback S3 credential.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use serde::{Deserialize, Serialize};
use thiserror::Error;
use ulid::Ulid;

use crate::errors::ConversionError;
use crate::structs::identity::auth::AuthContext;
use crate::structs::storage::backend_import::TokenGrant;

/// Access key prefix of the in-memory credentials query workers sign loopback requests with.
pub const QUERY_KEY_PREFIX: &str = "AQRY";

/// What a query credential may read: one bucket of one group, or the keys of it `reach` names.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReadScope {
    pub group_id: Ulid,
    pub bucket: String,
    /// The bucket's incarnation at admission; a bucket recreated under the name is another one.
    pub incarnation: u128,
    pub reach: ReadReach,
}

/// The keys of a bucket a read scope admits.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum ReadReach {
    /// Every key of the bucket.
    Bucket,
    /// Exactly one key, never a longer one that starts with it.
    File(String),
    /// Every key below a folder, such as a table root ending in `/`.
    Folder(String),
}

impl ReadReach {
    /// Whether a request for `key`, or for the bucket itself when `None`, is inside.
    pub fn admits(&self, key: Option<&str>) -> bool {
        match (self, key) {
            (Self::Bucket, _) => true,
            (Self::File(file), Some(key)) => key == file,
            (Self::Folder(folder), Some(key)) => key.starts_with(folder.as_str()),
            (Self::File(_) | Self::Folder(_), None) => false,
        }
    }
}

/// Whom a query grant acts for.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum GrantOwner {
    /// The caller, through the token its request validated; every request rechecks it.
    Caller(TokenGrant),
    /// An admitted job of the caller, through the token that admitted it. Every request rechecks
    /// its revocation, linked login and the caller's read of the object, not its lifetime.
    Job(TokenGrant),
    /// The node itself, for its own table collection: it reads its scopes without a user's
    /// permissions and never writes. No route hands such a grant to a caller.
    Node,
}

/// The single object a query may create: a fresh key, fenced by its expiry intent when it has one.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ResultScope {
    pub group_id: Ulid,
    pub bucket: String,
    pub incarnation: u128,
    pub key: String,
    pub query_id: Ulid,
    /// The expiry intent the publication must still find open; `None` keeps the result.
    pub intent: Option<ResultFence>,
}

/// The rows a result's publication transaction checks and writes: the intent row must still
/// hold `open`, and the published row records the minted version id.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ResultFence {
    pub intent_key: Vec<u8>,
    pub open: Vec<u8>,
    pub published_key: Vec<u8>,
}

/// Where an expiring result stands. A publication needs `Open`; the sweeper closes first, so a
/// late upload fails its fence, then purges exactly the published version.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum IntentState {
    Open,
    Closing { version_id: Option<Ulid> },
}

/// One expiring query result, keyed by its due time and query id.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ResultIntent {
    pub state: IntentState,
    pub group_id: Ulid,
    pub bucket: String,
    pub key: String,
    pub query_id: Ulid,
}

impl ResultIntent {
    pub fn to_bytes(&self) -> Result<Vec<u8>, ConversionError> {
        Ok(postcard::to_allocvec(self)?)
    }

    pub fn from_bytes(bytes: &[u8]) -> Result<Self, ConversionError> {
        Ok(postcard::from_bytes(bytes)?)
    }

    /// The intent row key: big-endian due time first, so a scan meets due rows first.
    pub fn key(expires_at_ms: u64, query_id: Ulid) -> Vec<u8> {
        let mut key = expires_at_ms.to_be_bytes().to_vec();
        key.extend_from_slice(&query_id.to_bytes());
        key
    }

    /// The due time an intent row key starts with.
    pub fn due_at(key: &[u8]) -> Option<u64> {
        Some(u64::from_be_bytes(key.get(..8)?.try_into().ok()?))
    }

    /// The row the publication writes the version id to, beside the intent row.
    pub fn published_key(intent_key: &[u8]) -> Vec<u8> {
        let mut key = intent_key.to_vec();
        key.push(PUBLISHED_SUFFIX);
        key
    }

    /// Whether a row key of the keyspace is an intent row rather than a published row.
    pub fn is_intent(key: &[u8]) -> bool {
        key.len() == INTENT_KEY_LEN
    }

    /// The fence a publication of this open intent must pass.
    pub fn fence(&self, intent_key: Vec<u8>) -> Result<ResultFence, ConversionError> {
        Ok(ResultFence {
            published_key: Self::published_key(&intent_key),
            open: self.to_bytes()?,
            intent_key,
        })
    }
}

/// Bytes of an intent row key: the due time and the query id.
const INTENT_KEY_LEN: usize = 8 + 16;
const PUBLISHED_SUFFIX: u8 = b'p';

/// The authority a query worker acts with: the caller's own context, narrowed to scopes.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct QueryGrant {
    pub auth: AuthContext,
    pub reads: Vec<ReadScope>,
    pub write: Option<ResultScope>,
    /// Never later than the caller's own credential expiry.
    pub expires_at_ms: u64,
    pub owner: GrantOwner,
}

impl QueryGrant {
    /// Whether the grant lets the worker read `key` of `bucket`.
    pub fn reads(&self, bucket: &str, key: Option<&str>) -> Option<&ReadScope> {
        (self.reads.iter()).find(|scope| scope.bucket == bucket && scope.reach.admits(key))
    }

    /// Whether the node itself owns the grant.
    pub fn node_owned(&self) -> bool {
        self.owner == GrantOwner::Node
    }
}

/// The signing pair a worker receives over its control pipe; never stored.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct QueryCredential {
    pub access_key: String,
    pub secret: String,
}

impl std::fmt::Debug for QueryCredential {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("QueryCredential")
            .field("access_key", &self.access_key)
            .finish_non_exhaustive()
    }
}

/// Mints and revokes the in-memory credentials of query workers. The S3 frontend implements
/// it; the node hands it to the worker supervisor.
pub trait QueryCredentialRegistrar: Send + Sync {
    fn register(&self, grant: QueryGrant) -> QueryCredential;
    fn revoke(&self, access_key: &str);
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum FileFormat {
    Parquet,
    ArrowIpc,
    Csv,
    Tsv,
    JsonLines,
    /// The sheets of an Excel workbook; one sheet is read as a table.
    Xlsx,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub enum FileCompression {
    #[default]
    None,
    Gzip,
    Zstd,
}

impl FileFormat {
    /// The format and compression a key's extensions name, such as `a.csv.gz`.
    pub fn of_key(key: &str) -> Option<(Self, FileCompression)> {
        let lower = key.to_ascii_lowercase();
        let (rest, compression) = match () {
            _ if lower.ends_with(".gz") => (&lower[..lower.len() - 3], FileCompression::Gzip),
            _ if lower.ends_with(".zst") => (&lower[..lower.len() - 4], FileCompression::Zstd),
            _ => (lower.as_str(), FileCompression::None),
        };
        let format = match rest.rsplit_once('.')?.1 {
            "parquet" => Self::Parquet,
            "arrow" | "arrows" | "ipc" | "feather" => Self::ArrowIpc,
            "csv" => Self::Csv,
            "tsv" | "tab" => Self::Tsv,
            "jsonl" | "ndjson" => Self::JsonLines,
            "xlsx" => Self::Xlsx,
            _ => return None,
        };
        // Parquet, Arrow IPC and XLSX compress inside the file.
        let wrapped = matches!(format, Self::Parquet | Self::ArrowIpc | Self::Xlsx);
        (!wrapped || compression == FileCompression::None).then_some((format, compression))
    }
}

/// One object a query reads, resolved and authorized by the node before the worker starts.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct InputFile {
    pub bucket: String,
    pub key: String,
    /// The exact version to read; the current version when absent.
    pub version_id: Option<String>,
    pub format: FileFormat,
    pub compression: FileCompression,
}

/// A table name SQL may use, bound to the files the node admitted for it.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct InputTable {
    pub alias: String,
    pub files: Vec<InputFile>,
    /// An Iceberg table instead of files.
    #[serde(default)]
    pub iceberg: Option<IcebergInput>,
}

/// An Iceberg table of a table bucket: the metadata file its pointer named, at a snapshot.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct IcebergInput {
    pub bucket: String,
    pub metadata_location: String,
    /// The current snapshot when absent.
    pub snapshot_id: Option<i64>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum ResultFormat {
    Json,
    ArrowIpc,
    Parquet,
    Csv,
    Tsv,
    Xlsx,
}

/// Where a materialized result goes; the grant's result scope allows exactly this key.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ResultTarget {
    pub bucket: String,
    pub key: String,
    pub format: ResultFormat,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum QueryTask {
    /// Schema, statistics and sample rows of one file.
    Inspect {
        file: InputFile,
        offset: u64,
        rows: u64,
    },
    /// One read-only statement over the admitted tables.
    Sql {
        sql: String,
        tables: Vec<InputTable>,
        /// Encoded inline bytes at most; the worker stops and marks the answer truncated.
        inline_max_bytes: u64,
        format: ResultFormat,
        target: Option<ResultTarget>,
    },
    /// The first Iceberg metadata of a new table at `location` from a REST create request.
    CreateTable {
        request: String,
        location: String,
        table_uuid: String,
    },
    /// Every file a table snapshot reaches, or all its snapshots reach, as `s3://` locations.
    TableFiles {
        input: IcebergInput,
        all_snapshots: bool,
    },
    /// An Iceberg REST commit checked against and applied to the current metadata.
    CommitTable {
        metadata: String,
        metadata_location: String,
        commit: String,
    },
    /// The spec of an `aruna query-job` and the inputs it stages, planned on this node.
    PlanJob {
        node_id: crate::id::NodeId,
        plan: JobPlan,
    },
    /// The next snapshot of a table from data files already stored in it, with their sizes:
    /// an append, or with a base snapshot a compaction that replaces `replaced`.
    FinishCommit {
        input: IcebergInput,
        files: Vec<CommitFile>,
        base_snapshot_id: Option<i64>,
        replaced: Vec<String>,
    },
    /// The columns, row count and first rows of an uploaded tabular file.
    PreviewTabular {
        #[serde(with = "crate::query::base64_bytes")]
        data: Vec<u8>,
        format: FileFormat,
        compression: FileCompression,
        /// The XLSX sheet to read; the first sheet with cells when absent.
        sheet: Option<String>,
        has_header: bool,
        sample_rows: u64,
    },
    /// An uploaded tabular file as one Parquet data file of a table: a new table's schema
    /// when `target_schema_json` is absent, else cast to that Iceberg schema.
    ConvertTabular {
        #[serde(with = "crate::query::base64_bytes")]
        data: Vec<u8>,
        format: FileFormat,
        compression: FileCompression,
        sheet: Option<String>,
        has_header: bool,
        target_schema_json: Option<String>,
        column_overrides: Vec<ColumnOverride>,
        sort_by: Vec<String>,
        lookup: Vec<String>,
    },
}

/// One column of an uploaded file with the Arrow type read and the Iceberg type it maps to.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct InferredColumn {
    pub name: String,
    /// An Iceberg primitive type, such as `long`, or `unsupported` for a nested column.
    pub iceberg_type: String,
    pub arrow_type: String,
    pub nullable: bool,
}

/// A caller's choice for one column of a new table: its Iceberg type or that it is required.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ColumnOverride {
    pub name: String,
    pub iceberg_type: Option<String>,
    pub nullable: Option<bool>,
}

/// One data file a finished job stored in its table, by `s3://` location and size.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct CommitFile {
    pub location: String,
    pub bytes: u64,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ColumnInfo {
    pub name: String,
    pub data_type: String,
    pub nullable: bool,
}

/// Statistics of one column chunk, with minimum and maximum as displayed text.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ColumnStats {
    pub column: String,
    pub null_count: Option<u64>,
    pub min: Option<String>,
    pub max: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RowGroupInfo {
    pub rows: u64,
    pub bytes: u64,
    pub columns: Vec<ColumnStats>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct FileReport {
    pub format: FileFormat,
    pub compression: FileCompression,
    pub columns: Vec<ColumnInfo>,
    /// Exact for Parquet and Arrow IPC; text formats are not counted.
    pub row_count: Option<u64>,
    pub row_groups: Vec<RowGroupInfo>,
    /// Sample rows from the requested offset, as JSON objects.
    pub rows: Vec<serde_json::Value>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum QueryOutput {
    Inspected(FileReport),
    /// Encoded rows returned inline.
    Rows {
        format: ResultFormat,
        columns: Vec<ColumnInfo>,
        #[serde(with = "crate::query::base64_bytes")]
        data: Vec<u8>,
        row_count: u64,
        truncated: bool,
    },
    /// Rows written to the result target.
    Stored {
        bucket: String,
        key: String,
        row_count: u64,
        bytes: u64,
    },
    /// Table metadata as JSON and the file it is to be written to.
    Metadata {
        location: String,
        json: String,
    },
    /// File locations, sorted.
    Files {
        files: Vec<String>,
    },
    /// A planned job: its spec as JSON, the inputs it stages, and for a compaction the snapshot
    /// it read and the data files it replaces.
    Planned {
        spec: String,
        inputs: Vec<PlannedInput>,
        base_snapshot_id: Option<i64>,
        replaced: Vec<String>,
    },
    /// The next metadata of a finished commit and the manifest files it names, to be stored
    /// create-only before the pointer moves.
    Committed {
        location: String,
        json: String,
        snapshot_id: i64,
        manifests: Vec<ManifestBytes>,
    },
    /// What an uploaded file holds, with its sheets when it is a workbook.
    TabularPreview {
        format: FileFormat,
        compression: FileCompression,
        sheets: Vec<String>,
        selected_sheet: Option<String>,
        columns: Vec<InferredColumn>,
        row_count: u64,
        rows: Vec<serde_json::Value>,
    },
    /// An uploaded file as Parquet whose fields carry the ids of the Iceberg schema it names.
    ConvertedParquet {
        schema_json: String,
        #[serde(with = "crate::query::base64_bytes")]
        parquet_bytes: Vec<u8>,
        row_count: u64,
        columns: Vec<InferredColumn>,
    },
}

/// What a query job is planned from: its tables as the node admitted them.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum JobPlan {
    Sql {
        sql: String,
        tables: Vec<InputTable>,
    },
    /// The rows of `source`, sorted and written in the current schema of `target`.
    Ingest {
        source: InputTable,
        target: IcebergInput,
        sort_by: Vec<String>,
        lookup: Vec<String>,
        target_bytes: u64,
    },
    /// The current snapshot of `table`, rewritten into target-sized files.
    Compact {
        table: IcebergInput,
        target_bytes: u64,
    },
}

/// One object a planned job stages at `/query/f<index>`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PlannedInput {
    pub index: usize,
    pub bucket: String,
    pub key: String,
    pub version_id: Option<String>,
}

/// One manifest or manifest list a worker built in memory.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ManifestBytes {
    pub location: String,
    #[serde(with = "crate::query::base64_bytes")]
    pub bytes: Vec<u8>,
}

#[derive(Clone, Debug, Error, PartialEq, Eq, Serialize, Deserialize)]
pub enum QueryError {
    /// The statement or request is not allowed: DDL, DML, an unknown table or an unread file.
    #[error("the query was refused: {0}")]
    Refused(String),
    /// The statement ran and failed, including a denied or unreadable input file.
    #[error("the query failed: {0}")]
    Failed(String),
    #[error("the query ran past its deadline")]
    Deadline,
    /// The result key has history, or the result expired before it was written.
    #[error("the result was not written: {0}")]
    Taken(String),
    /// A commit requirement no longer holds; the client retries on fresh metadata.
    #[error("the commit conflicts with the current table: {0}")]
    Conflict(String),
    /// Every worker slot of the class is taken.
    #[error("too many queries are running; retry later")]
    Busy,
    /// The worker could not start, or ended without an answer.
    #[error("the query worker is unavailable: {0}")]
    Unavailable(String),
    #[error("the inline result framing needs {minimum} bytes, above the {cap} byte limit")]
    InlineTooLarge { minimum: u64, cap: u64 },
}

/// Capacity classes that share the worker budget; catalog and maintenance work keep their own
/// slots so slow SQL never starves a commit.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum WorkClass {
    Interactive,
    Catalog,
    Maintenance,
}

/// One task for a fresh worker process of `class`, acting under `grant`; never persisted.
#[derive(Clone, Debug, PartialEq)]
pub enum QueryEffect {
    Run {
        class: WorkClass,
        grant: Box<QueryGrant>,
        task: Box<QueryTask>,
    },
}

/// Runs one task in a fresh worker process under `grant`.
#[async_trait::async_trait]
pub trait QueryRunner: Send + Sync {
    async fn run(
        &self,
        class: WorkClass,
        grant: QueryGrant,
        task: QueryTask,
    ) -> Result<QueryOutput, QueryError>;
}

pub(crate) mod base64_bytes {
    use base64::Engine;
    use base64::engine::general_purpose::STANDARD;
    use serde::{Deserialize, Deserializer, Serializer};

    pub fn serialize<S: Serializer>(bytes: &[u8], serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(&STANDARD.encode(bytes))
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Vec<u8>, D::Error> {
        let text = String::deserialize(deserializer)?;
        STANDARD.decode(text).map_err(serde::de::Error::custom)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn formats_follow_extensions() {
        let cases = [
            (
                "a/b.parquet",
                Some((FileFormat::Parquet, FileCompression::None)),
            ),
            ("t.CSV.gz", Some((FileFormat::Csv, FileCompression::Gzip))),
            ("t.tsv.zst", Some((FileFormat::Tsv, FileCompression::Zstd))),
            (
                "t.jsonl",
                Some((FileFormat::JsonLines, FileCompression::None)),
            ),
            (
                "t.arrow",
                Some((FileFormat::ArrowIpc, FileCompression::None)),
            ),
            ("t.parquet.gz", None),
            ("Book.XLSX", Some((FileFormat::Xlsx, FileCompression::None))),
            ("t.xlsx.gz", None),
            ("t.xlsx.zst", None),
            ("t.xls", None),
            ("t.txt", None),
            ("noext", None),
        ];
        for (key, expected) in cases {
            assert_eq!(FileFormat::of_key(key), expected, "{key}");
        }
    }

    #[test]
    fn grants_bound_reads() {
        let scope = |reach: ReadReach| ReadScope {
            group_id: Ulid(1),
            bucket: "data".to_string(),
            incarnation: 7,
            reach,
        };
        let grant = QueryGrant {
            auth: AuthContext::new(
                crate::user::id::UserId::nil(crate::structs::identity::realm::RealmId::from_bytes(
                    [1; 32],
                )),
                crate::structs::identity::realm::RealmId::from_bytes([1; 32]),
            ),
            reads: vec![scope(ReadReach::Folder("runs/".into()))],
            write: None,
            expires_at_ms: 1,
            owner: GrantOwner::Node,
        };
        assert!(grant.reads("data", Some("runs/a.csv")).is_some());
        assert!(grant.reads("data", Some("other/a.csv")).is_none());
        assert!(grant.reads("data", None).is_none());
        assert!(grant.reads("else", Some("runs/a.csv")).is_none());
    }

    #[test]
    fn files_match_exactly() {
        // A file grant never admits a longer key that merely starts with the file's key.
        let file = ReadReach::File("runs/a.csv".into());
        assert!(file.admits(Some("runs/a.csv")));
        assert!(!file.admits(Some("runs/a.csv.bak")));
        assert!(!file.admits(Some("runs/a.csv/x")));
        assert!(!file.admits(None));
        let folder = ReadReach::Folder("_tables/lab/runs/x/".into());
        assert!(folder.admits(Some("_tables/lab/runs/x/data/p.parquet")));
        assert!(!folder.admits(Some("_tables/lab/runs/xy/data/p.parquet")));
        assert!(ReadReach::Bucket.admits(None));
    }

    #[test]
    fn intent_keys_order() {
        let early = ResultIntent::key(5, Ulid(9));
        let late = ResultIntent::key(6, Ulid(1));
        assert!(early < late);
        assert_eq!(ResultIntent::due_at(&late), Some(6));
        let published = ResultIntent::published_key(&early);
        assert!(ResultIntent::is_intent(&early) && !ResultIntent::is_intent(&published));
    }

    #[test]
    fn credentials_hide_secrets() {
        let credential = QueryCredential {
            access_key: "AQRY1".to_string(),
            secret: "hidden".to_string(),
        };
        assert!(!format!("{credential:?}").contains("hidden"));
    }
}
