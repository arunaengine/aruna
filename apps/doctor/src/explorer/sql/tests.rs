//! Tests the SQL commands on databases that hold the sample rows of the current storage layout.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::BTreeSet;
use std::path::{Path, PathBuf};

use crate::tests::fixtures::named_kind;
use aruna_core::keyspaces::{
    BLOB_LOCATIONS_KEYSPACE, BLOB_VERSIONS_KEYSPACE, CONNECTOR_SECRET_KEYSPACE, GROUP_KEYSPACE,
    JOB_KEYSPACE, KEYSPACE_CATALOG, NODE_STATE_KEY, NODE_STATE_KEYSPACE, ONBOARDING_KEYSPACE,
    PENDING_LOCATION_KEYSPACE, REPLICATION_JOB_KEYSPACE, S3_BUCKET_KEYSPACE, S3_SESSION_KEYSPACE,
    SYNC_OUTBOX_KEYSPACE, UPLOAD_KEYSPACE, USER_ACCESS_KEYSPACE, USER_KEYSPACE,
};
use aruna_core::onboarding::{OnboardingMode, OnboardingPurpose, OnboardingSecretRecord};
use aruna_core::structs::execution::job::input::JobPayload;
use aruna_core::structs::execution::job::local::{JobError, JobErrorKind, JobRecord};
use aruna_core::structs::identity::node_layout::{LAYOUT_NUMBER, LAYOUT_ROW, encode_layout};
use aruna_core::structs::identity::node_state::{PersistedNodeIdentity, PersistedNodeState};
use aruna_core::structs::identity::user::User;
use aruna_core::structs::storage::blob::{
    ArchiveKey, BackendLocation, BlobVersion, BlobVersionState, VersionKey,
};
use aruna_core::structs::storage::multipart::MultipartUpload;
use aruna_core::structs::storage::replication_queue::BlobJobRecord;
use base64::Engine as _;
use commonstorage::{Database, KeyspaceOptions, OpenOptions};
use rusqlite::Connection;
use rusqlite::types::Value;
use tempfile::{TempDir, tempdir};
use ulid::Ulid;

use super::columns::PLAIN_TABLES;
use super::engine::Engine;
use super::export::{ExportPlan, ExportSummary, export_tables};
use super::prompt::{run_prompt, run_query};
use super::secrets::hidden_reason;
use super::tables::VIEWS;
use crate::cli::SqlFormat;
use crate::explorer::ExplorerError;
use crate::explorer::reader::{KeyRange, Reader};

const BUCKET: &str = "upgrade-check";
const OBJECT: &str = "objects/sample.bin";
/// A value no output may hold, in any spelling.
const MARKER: &str = "correct-horse-battery";

type StoredRow = (String, Vec<u8>, Vec<u8>);

/// The sample rows of `domain/core/tests/layouts`, as a node of this layout writes them.
fn sample_rows() -> Vec<StoredRow> {
    let path = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../domain/core/tests/layouts")
        .join(format!("{LAYOUT_NUMBER}.json"));
    let golden: serde_json::Value = serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap();
    let field = |record: &serde_json::Value, name: &str| record[name].as_str().unwrap().to_string();
    let records = golden["records"].as_array().unwrap().iter();
    let rows = records.map(|record| {
        let bytes = |name| hex::decode(field(record, name)).unwrap();
        (field(record, "keyspace"), bytes("key"), bytes("value"))
    });
    rows.collect()
}

fn sample_row(keyspace: &str) -> StoredRow {
    let mut rows = sample_rows().into_iter();
    rows.find(|(name, ..)| name == keyspace).unwrap()
}

fn write_rows(path: &Path, rows: Vec<StoredRow>) {
    let db = Database::open(named_kind(), path, OpenOptions::new()).unwrap();
    let mut batch = db.batch();
    for (keyspace, key, value) in rows {
        let rows = db.keyspace(&keyspace, KeyspaceOptions::default()).unwrap();
        batch.insert(&rows, key, value);
    }
    batch.commit().unwrap();
}

/// A folder with a sample database in `db`; exports go beside it.
fn sample_database() -> (TempDir, PathBuf) {
    let temp = tempdir().unwrap();
    let path = temp.path().join("db");
    write_rows(&path, sample_rows());
    (temp, path)
}

fn open(path: &Path) -> Result<Engine, ExplorerError> {
    Engine::open(Reader::open(path.to_str().unwrap())?)
}

fn cells(connection: &Connection, sql: &str) -> Vec<Vec<Value>> {
    let mut statement = connection.prepare(sql).unwrap();
    let width = statement.column_count();
    let rows = statement.query_map([], |row| (0..width).map(|at| row.get(at)).collect());
    rows.unwrap().collect::<Result<_, _>>().unwrap()
}

fn answer(engine: &Engine, sql: &str, format: SqlFormat) -> String {
    let mut output = Vec::new();
    run_query(engine, sql, format, &mut output).unwrap();
    String::from_utf8(output).unwrap()
}

fn text(value: &str) -> Value {
    Value::Text(value.to_string())
}

/// Every stored pair by keyspace, to compare a database before and after a command.
fn stored_pairs(path: &Path) -> Vec<StoredRow> {
    let reader = Reader::open(path.to_str().unwrap()).unwrap();
    let mut found = Vec::new();
    for keyspace in reader.keyspaces() {
        for pair in reader.pairs(keyspace, KeyRange::all()).unwrap() {
            let (key, value) = pair.unwrap();
            found.push((keyspace.to_string(), key, value));
        }
    }
    found
}

fn export(engine: &Engine, path: &Path, target: &Path, tables: &[&str]) -> ExportSummary {
    let plan = ExportPlan {
        target: target.to_path_buf(),
        tables: tables.iter().map(ToString::to_string).collect(),
        overwrite: false,
    };
    export_tables(engine, path, &plan).unwrap()
}

#[test]
fn answers_plain_questions() {
    let (_temp, path) = sample_database();
    let engine = open(&path).unwrap();
    let read = |sql: &str| cells(&engine.connection, sql);

    let head = "SELECT version_id FROM blob_heads WHERE key = 'upgrade-check/objects/sample.bin'";
    assert_eq!(read(head).len(), 1);
    let users = read("SELECT name, email, subjects, deactivated FROM users");
    let subjects = text("[\"oidc|sample\"]");
    let expected = vec![
        text("Sample Admin"),
        text("admin@example.org"),
        subjects,
        Value::Integer(0),
    ];
    assert_eq!(users, vec![expected]);
    let owned = "SELECT g.group_id, u.name FROM groups g JOIN users u ON u.user_id = g.owner";
    let group = read(owned);
    assert_eq!(
        group,
        vec![vec![
            text("01JW0000000000000000000003"),
            text("Sample Admin")
        ]]
    );
    let objects = read("SELECT bucket, object_key, state, blake3 FROM objects");
    let hash = text(&"77".repeat(32));
    assert_eq!(
        objects,
        vec![vec![text(BUCKET), text(OBJECT), text("stored"), hash]]
    );
    let sizes = read(
        "SELECT o.size = l.size, l.stored_size > 0 FROM objects o \
         JOIN blob_locations l ON l.blake3 = o.blake3",
    );
    assert_eq!(sizes, vec![vec![Value::Integer(1), Value::Integer(1)]]);
    let jobs = read("SELECT kind, state, created_at FROM jobs");
    let created = text("2026-09-21T15:38:20.000Z");
    assert_eq!(jobs, vec![vec![text("execution"), text("queued"), created]]);
    let queues = read("SELECT queue FROM queues WHERE waiting > 0 ORDER BY queue");
    let queues: Vec<_> = queues.into_iter().flatten().collect();
    assert!(queues.contains(&text("blob_replication_jobs")));
    assert!(queues.contains(&text("blob_pending_cleanups")));
    let realm = read("SELECT description, node_count, nodes FROM realm_config");
    assert_eq!(
        realm,
        vec![vec![text("sample realm"), Value::Integer(0), text("[]")]]
    );
}

#[test]
fn decodes_sample_rows() {
    let (_temp, path) = sample_database();
    let engine = open(&path).unwrap();
    for plain in PLAIN_TABLES {
        let name = plain.keyspace;
        let statuses = cells(
            &engine.connection,
            &format!("SELECT DISTINCT status FROM {name}"),
        );
        let expected: &[_] = &[vec![text("decoded")]];
        assert!(
            statuses.is_empty() || statuses == expected,
            "{name}: {statuses:?}"
        );
        // Bytes no decoder takes still fill every column.
        assert_eq!(
            (plain.read)(&[], &[0xff; 3]).cells.len(),
            plain.columns.len(),
            "{name}"
        );
    }
    for table in &engine.source.tables {
        let names: Vec<_> = table.columns().map(|column| column.name).collect();
        assert_eq!(names.iter().collect::<BTreeSet<_>>().len(), names.len());
        assert!(VIEWS.iter().all(|view| view.name != table.name));
        assert_ne!(table.name, "tables");
    }
    for view in VIEWS {
        let mut query = engine
            .connection
            .prepare(&format!("SELECT * FROM {}", view.name));
        let query = query.as_mut().unwrap();
        let names: Vec<_> = query.column_names().collect();
        assert_eq!(names.join(", "), view.columns);
        let known = |name: &&str| engine.source.table(name).is_some();
        assert!(view.sources.iter().all(known), "{}", view.name);
    }
}

#[test]
fn filters_seek_rows() {
    let (_temp, path) = sample_database();
    let engine = open(&path).unwrap();
    let plan = |sql: &str| {
        let steps = cells(&engine.connection, &format!("EXPLAIN QUERY PLAN {sql}"));
        steps
            .into_iter()
            .map(|step| format!("{:?}", step[3]))
            .collect::<String>()
    };
    let scan = "VIRTUAL TABLE INDEX 0:";
    assert!(plan("SELECT * FROM users").contains(scan));
    for table in PLAIN_TABLES {
        for seek in table.seeks {
            let columns = seek.columns.join(", ");
            let rows = cells(
                &engine.connection,
                &format!("SELECT {columns}, key_hex FROM {}", table.keyspace),
            );
            for row in rows {
                let filters = seek
                    .columns
                    .iter()
                    .zip(&row)
                    .map(|(column, cell)| match cell {
                        Value::Text(cell) => format!("{column} = '{cell}'"),
                        other => panic!("{column} holds {other:?}"),
                    });
                let filters: Vec<_> = filters.collect();
                let query = format!(
                    "SELECT key_hex FROM {} WHERE {}",
                    table.keyspace,
                    filters.join(" AND ")
                );
                assert!(!plan(&query).contains(scan), "{query}");
                let found = cells(&engine.connection, &query);
                assert!(
                    found.contains(&vec![row[seek.columns.len()].clone()]),
                    "{query}"
                );
            }
        }
    }
    let join = plan("SELECT size FROM objects WHERE bucket = 'upgrade-check' LIMIT 1");
    assert_eq!(join.matches("VIRTUAL TABLE INDEX").count(), 4);
    assert!(!join.contains(scan), "{join}");
}

#[test]
fn or_keeps_matches() {
    let temp = tempdir().unwrap();
    let path = temp.path().join("db");
    let (name, _, value) = sample_row(S3_BUCKET_KEYSPACE);
    let rows = ["alpha", "bravo"].map(|key| (name.clone(), key.into(), value.clone()));
    write_rows(&path, rows.into());
    let engine = open(&path).unwrap();
    let query = "SELECT bucket FROM s3_buckets WHERE bucket = 'alpha' OR key = 'bravo' ORDER BY 1";
    let found = cells(&engine.connection, query);
    assert_eq!(found, vec![vec![text("alpha")], vec![text("bravo")]]);
}

#[test]
fn shows_pending_archives() {
    let (_temp, path) = sample_database();
    let (.., stored) = sample_row(BLOB_LOCATIONS_KEYSPACE);
    let location = BackendLocation::from_bytes(&stored).unwrap();
    let archive = ArchiveKey::of(&location);
    let pending = PENDING_LOCATION_KEYSPACE.to_string();
    let (name, key, value) = sample_row(BLOB_VERSIONS_KEYSPACE);
    let mut version = BlobVersion::from_bytes(&value).unwrap();
    let row = (pending, archive.to_bytes(), stored);
    version.state = BlobVersionState::PendingContent {
        archive,
        source: None,
    };
    write_rows(&path, vec![(name, key, version.to_bytes().unwrap()), row]);
    let engine = open(&path).unwrap();
    let query = "SELECT o.state, o.size, v.size, v.path FROM objects o \
                 JOIN object_versions v ON v.version_id = o.version_id AND v.backend = o.backend";
    let size = Value::Integer(i64::try_from(location.blob_size).unwrap());
    let expected = vec![
        text("pending"),
        size.clone(),
        size,
        text(&location.backend_path),
    ];
    assert_eq!(cells(&engine.connection, query), vec![expected]);
}

#[test]
fn counts_every_queue() {
    let view = VIEWS.iter().find(|view| view.name == "queues").unwrap();
    let queues = KEYSPACE_CATALOG
        .iter()
        .filter(|name| name.ends_with("_queue"));
    let missing: Vec<_> = queues.filter(|name| !view.sources.contains(name)).collect();
    assert!(missing.is_empty(), "{missing:?}");
}

#[test]
fn finds_readable_keys() {
    let (_temp, path) = sample_database();
    let engine = open(&path).unwrap();
    for table in engine.source.tables.iter().filter(|table| table.stored) {
        let name = &table.name;
        let keys = cells(
            &engine.connection,
            &format!("SELECT key, key_hex FROM {name}"),
        );
        for key in keys {
            let find = |column: &str, operator: &str, at: usize| {
                let query = format!("SELECT key_hex FROM {name} WHERE {column} {operator} ?1");
                let mut query = engine.connection.prepare(&query).unwrap();
                let rows = query.query_map([&key[at]], |row| row.get(0)).unwrap();
                rows.collect::<Result<Vec<Value>, _>>().unwrap()
            };
            assert_eq!(find("key", "=", 0), [key[1].clone()], "{name}");
            assert_eq!(find("key_hex", "=", 1), [key[1].clone()], "{name}");
            assert!(find("key_hex", ">=", 1).contains(&key[1]), "{name}");
            assert!(find("key_hex", "<=", 1).contains(&key[1]), "{name}");
            assert!(!find("key_hex", "<", 1).contains(&key[1]), "{name}");
        }
    }
}

#[test]
fn marks_unreadable_rows() {
    let (_temp, path) = sample_database();
    let rows = [GROUP_KEYSPACE, USER_KEYSPACE, "later_release"];
    let rows = rows.map(|name| (name.to_string(), b"broken".to_vec(), vec![0xff; 3]));
    write_rows(&path, rows.into());
    let engine = open(&path).unwrap();
    let read = |table: &str| {
        let query = format!(
            "SELECT status, value, value_hex, value_bytes, problem IS NOT NULL \
             FROM {table} WHERE key = 'broken'"
        );
        cells(&engine.connection, &query).remove(0)
    };
    let three = Value::Integer(3);
    let yes = Value::Integer(1);
    assert_eq!(
        read("groups"),
        [
            text("unreadable"),
            Value::Null,
            text("ffffff"),
            three.clone(),
            yes.clone()
        ]
    );
    assert_eq!(
        read("users"),
        [
            text("unreadable"),
            Value::Null,
            Value::Null,
            three.clone(),
            yes.clone()
        ]
    );
    assert_eq!(
        read("later_release"),
        [text("not decoded"), Value::Null, Value::Null, three, yes]
    );
}

#[test]
fn refuses_every_write() {
    let (temp, path) = sample_database();
    let before = stored_pairs(&path);
    let stolen = temp.path().join("copy.db");
    {
        let engine = open(&path).unwrap();
        let stolen = stolen.display();
        for statement in [
            "INSERT INTO users (name) VALUES ('x')",
            "UPDATE users SET name = 'x'",
            "DELETE FROM users",
            "DROP TABLE users",
            "CREATE TABLE extra (name TEXT)",
            "CREATE TEMP TABLE extra AS SELECT * FROM users",
            "PRAGMA writable_schema = ON",
            &format!("ATTACH '{stolen}' AS copy"),
            &format!("VACUUM INTO '{stolen}'"),
        ] {
            let answer = run_query(&engine, statement, SqlFormat::Table, &mut Vec::new());
            let error = answer.unwrap_err().to_string();
            // SQLite refuses a write to a read-only virtual table before the authorizer sees it.
            let refused = ["refused: ", "may not be modified"];
            let refused = refused.iter().any(|text| error.contains(text));
            assert!(refused, "{statement}: {error}");
        }
        assert_eq!(cells(&engine.connection, "SELECT name FROM users").len(), 1);
        // A table of the catalog the database does not have reads as empty and stays absent.
        assert!(cells(&engine.connection, "SELECT * FROM node_vault").is_empty());
    }
    assert!(!stolen.exists());
    assert_eq!(stored_pairs(&path), before);
}

#[test]
fn refuses_running_node() {
    let (_temp, path) = sample_database();
    let running = Database::open(named_kind(), &path, OpenOptions::new()).unwrap();
    let error = open(&path).err().unwrap().to_string();
    assert!(error.contains("is in use; stop the node first"), "{error}");
    drop(running);
    assert!(open(&path).is_ok());
}

#[test]
fn refuses_foreign_database() {
    let (temp, path) = sample_database();
    let missing = open(&temp.path().join("absent")).err().unwrap();
    assert!(matches!(missing, ExplorerError::MissingDatabase(_)));
    assert!(!temp.path().join("absent").exists());
    let newer = encode_layout(LAYOUT_NUMBER + 1).to_vec();
    let row = (NODE_STATE_KEYSPACE.to_string(), LAYOUT_ROW.to_vec(), newer);
    write_rows(&path, vec![row]);
    let error = open(&path).err().unwrap().to_string();
    assert!(
        error.contains(&format!("layout {}", LAYOUT_NUMBER + 1)),
        "{error}"
    );
}

#[test]
fn exports_read_back() {
    let (temp, path) = sample_database();
    let odd = "it's a \\ \"name\"\nwith ünicode";
    let mut group = sample_row(GROUP_KEYSPACE);
    let mut renamed = aruna_core::structs::identity::group::Group::from_bytes(&group.2).unwrap();
    renamed.display_name = odd.to_string();
    (group.1[0], group.2) = (9, postcard::to_allocvec(&renamed).unwrap());
    write_rows(&path, vec![group]);
    let engine = open(&path).unwrap();
    let (script, file) = (temp.path().join("all.sql"), temp.path().join("all.sqlite"));
    let summary = export(&engine, &path, &script, &[]);
    assert_eq!(export(&engine, &path, &file, &[]).tables, summary.tables);
    assert_eq!(summary.tables[GROUP_KEYSPACE], 2);
    assert_eq!(summary.views.len(), VIEWS.len());

    let from_script = Connection::open_in_memory().unwrap();
    let statements = std::fs::read_to_string(&script).unwrap();
    from_script.execute_batch(&statements).unwrap();
    let from_file = Connection::open(&file).unwrap();
    for copy in [&from_script, &from_file] {
        for name in summary.tables.keys() {
            let table = engine.source.table(name).unwrap();
            let names: Vec<_> = table.columns().map(|column| column.name).collect();
            let query = format!("SELECT {} FROM \"{name}\"", names.join(", "));
            assert_eq!(
                cells(copy, &query),
                cells(&engine.connection, &query),
                "{name}"
            );
        }
        for view in VIEWS {
            let query = format!("SELECT * FROM {}", view.name);
            assert_eq!(cells(copy, &query), cells(&engine.connection, &query));
        }
        let found = cells(copy, "SELECT name FROM groups WHERE name LIKE 'it%'");
        assert_eq!(found, vec![vec![text(odd)]]);
    }
}

#[test]
fn export_takes_choice() {
    let (temp, path) = sample_database();
    let engine = open(&path).unwrap();
    let target = temp.path().join("some.sql");
    let summary = export(&engine, &path, &target, &["users", "objects", "objects"]);
    let tables: Vec<_> = summary.tables.keys().map(String::as_str).collect();
    assert_eq!(
        tables,
        [
            "blob_heads",
            "blob_locations",
            "blob_versions",
            "pending_locations",
            "users"
        ]
    );
    assert_eq!(summary.views, ["objects"]);
}

#[test]
fn export_keeps_files() {
    let (temp, path) = sample_database();
    let engine = open(&path).unwrap();
    let target = temp.path().join("kept.sql");
    std::fs::write(&target, "mine").unwrap();
    let refused = |target: PathBuf, tables: &[&str]| {
        let plan = ExportPlan {
            target,
            tables: tables.iter().map(ToString::to_string).collect(),
            overwrite: false,
        };
        export_tables(&engine, &path, &plan)
            .unwrap_err()
            .to_string()
    };
    assert!(refused(target.clone(), &["users"]).contains("exists already"));
    assert!(refused(temp.path().join("new.txt"), &[]).contains("must end in .sql"));
    assert!(refused(temp.path().join("new.sql"), &["user"]).contains("user"));
    assert!(refused(path.join("new.sql"), &["users"]).contains("inside the database"));
    assert_eq!(std::fs::read_to_string(&target).unwrap(), "mine");
    let files = std::fs::read_dir(temp.path()).unwrap().count();
    assert_eq!(files, 2, "a refused export leaves no file behind");

    let plan = ExportPlan {
        target: target.clone(),
        tables: vec!["users".to_string()],
        overwrite: true,
    };
    export_tables(&engine, &path, &plan).unwrap();
    assert!(
        std::fs::read_to_string(&target)
            .unwrap()
            .contains("Sample Admin")
    );
}

#[test]
fn prompt_answers_lines() {
    let (_temp, path) = sample_database();
    let engine = open(&path).unwrap();
    let run = |lines: &str, interactive: bool| {
        let mut output = Vec::new();
        let input = &mut lines.as_bytes();
        let done = run_prompt(&engine, SqlFormat::Table, input, &mut output, interactive);
        (done, String::from_utf8(output).unwrap())
    };
    let lines = "SELECT absent FROM users\n\n.columns users\nSELECT name FROM users;\n.quit\nx\n";
    let (done, output) = run(lines, true);
    done.unwrap();
    assert!(output.starts_with("Views:\n"));
    assert!(output.contains("\n  users "));
    assert!(output.contains("error: the query failed: no such column: absent"));
    assert!(output.contains("detail columns: key, value, problem"));
    assert!(output.contains("Sample Admin\n(1 row)\n"));
    assert!(output.ends_with("sql> "));

    let (done, output) = run("SELECT name FROM users\n", false);
    done.unwrap();
    assert_eq!(output, "name\n------------\nSample Admin\n(1 row)\n");
    let (done, output) = run("SELECT absent FROM users\nSELECT 1\n", false);
    assert!(done.is_err());
    assert_eq!(output, "");
}

/// Rows with [`MARKER`] in every place that can hold a secret.
fn secret_rows() -> Vec<StoredRow> {
    let marker = || MARKER.to_string();
    let hidden = KEYSPACE_CATALOG
        .iter()
        .filter(|name| hidden_reason(name).is_some());
    let bytes = |name: &&str| (name.to_string(), vec![0xfe], MARKER.as_bytes().to_vec());
    let mut rows: Vec<_> = hidden.map(bytes).collect();
    rows.push(bytes(&"later_release"));
    // A sealed value cut in half, as a damaged row would be.
    rows.push((
        CONNECTOR_SECRET_KEYSPACE.to_string(),
        vec![0xfd],
        [&[0; 8], MARKER.as_bytes()].concat(),
    ));

    let (name, key, value) = sample_row(USER_KEYSPACE);
    let mut user = User::from_bytes(&value).unwrap();
    user.attributes.insert("api_token".to_string(), marker());
    rows.push((name, key, postcard::to_allocvec(&user).unwrap()));

    let (name, _, value) = sample_row(BLOB_VERSIONS_KEYSPACE);
    let mut version = BlobVersion::from_bytes(&value).unwrap();
    version
        .metadata
        .insert("x-session-token".to_string(), marker());
    let link = format!("https://host/file?signature={MARKER}");
    version.metadata.insert("from".to_string(), link.clone());
    let key = VersionKey::new(BUCKET, "secret", Ulid::from_bytes([1; 16]));
    rows.push((name, key.to_bytes().unwrap(), version.to_bytes().unwrap()));

    let (name, key, value) = sample_row(UPLOAD_KEYSPACE);
    let mut upload = MultipartUpload::from_bytes(&value).unwrap();
    upload.metadata.insert("password".to_string(), marker());
    rows.push((name, key, upload.to_bytes().unwrap()));

    let (name, key, value) = sample_row(JOB_KEYSPACE);
    let mut job = JobRecord::from_bytes(&value).unwrap();
    let JobPayload::Execution(spec) = &mut job.payload else {
        panic!("the sample job runs a container");
    };
    spec.command = vec!["login".to_string(), marker()];
    job.last_error = Some(JobError {
        message: format!("GET {link} failed"),
        kind: JobErrorKind::Retryable,
        locked: false,
    });
    rows.push((name, key, job.to_bytes().unwrap()));

    let (name, key, value) = sample_row(REPLICATION_JOB_KEYSPACE);
    let mut job = BlobJobRecord::from_bytes(&value).unwrap();
    job.last_error = Some(format!("no answer from https://node:{MARKER}@host/"));
    rows.push((name, key, job.to_bytes().unwrap()));

    let (name, _, value) = sample_row(NODE_STATE_KEYSPACE);
    let mut state: PersistedNodeState = postcard::from_bytes(&value).unwrap();
    state.onboarding_sync_ticket = Some(marker());
    state.identity = PersistedNodeIdentity::Management {
        realm_private_pem: marker(),
    };
    let state = postcard::to_allocvec(&state).unwrap();
    rows.push((name, NODE_STATE_KEY.to_vec(), state));

    // The sample nonce has the bytes of the sample content hash, which outputs may show.
    let (name, key, mut value) = sample_row(S3_SESSION_KEYSPACE);
    let nonce = value.windows(24).position(|part| part == [0x66; 24]);
    value[nonce.unwrap()..][..24].fill(b'q');
    rows.push((name, key, value));

    let record = OnboardingSecretRecord {
        enrollment_id: Ulid::from_bytes([2; 16]),
        secret_hash: marker(),
        mode: OnboardingMode::Management,
        purpose: OnboardingPurpose::InitialAdministrator,
        expires_at: 1,
        claimed_node_id: None,
    };
    let record = postcard::to_allocvec(&record).unwrap();
    rows.push((ONBOARDING_KEYSPACE.to_string(), b"secret".to_vec(), record));
    rows
}

/// The spellings of secret bytes an output could use.
fn spellings(secret: &[u8]) -> Vec<String> {
    let numbers: Vec<_> = secret.iter().map(ToString::to_string).collect();
    vec![
        String::from_utf8_lossy(secret).to_string(),
        hex::encode(secret),
        base64::engine::general_purpose::STANDARD_NO_PAD.encode(secret),
        base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(secret),
        numbers.join(","),
        numbers.join(", "),
    ]
}

#[test]
fn hides_every_secret() {
    let (temp, path) = sample_database();
    let before = stored_pairs(&path);
    write_rows(&path, secret_rows());
    let mut needles = spellings(MARKER.as_bytes());
    // The secrets of the sample rows: the node key, the nonces of sealed keys and token hashes.
    for secret in [[0x22; 32].as_slice(), &[0x55; 24], &[b'q'; 24]] {
        needles.extend(spellings(secret));
    }
    for secret in [
        "sample issuer key",
        "sample delegation",
        "sample session token hash",
        "sample previous token hash",
        "sample login token hash",
    ] {
        needles.extend(spellings(secret.as_bytes()));
    }

    let engine = open(&path).unwrap();
    let mut outputs = Vec::new();
    for table in &engine.source.tables {
        let names: Vec<_> = table.columns().map(|column| column.name).collect();
        let query = format!("SELECT {} FROM \"{}\"", names.join(", "), table.name);
        for format in [SqlFormat::Table, SqlFormat::Json, SqlFormat::Csv] {
            outputs.push((query.clone(), answer(&engine, &query, format)));
        }
    }
    for view in VIEWS {
        let query = format!("SELECT * FROM {}", view.name);
        outputs.push((query.clone(), answer(&engine, &query, SqlFormat::Csv)));
    }
    let lines = ".tables\nSELECT value FROM user_access\n".as_bytes();
    let mut prompt = Vec::new();
    run_prompt(&engine, SqlFormat::Json, &mut &*lines, &mut prompt, true).unwrap();
    outputs.push(("prompt".into(), String::from_utf8(prompt).unwrap()));
    for name in ["all.sql", "all.sqlite"] {
        let target = temp.path().join(name);
        export(&engine, &path, &target, &[]);
        let bytes = std::fs::read(&target).unwrap();
        outputs.push((name.into(), String::from_utf8_lossy(&bytes).to_string()));
    }
    let mut leaks = Vec::new();
    for (source, output) in &outputs {
        let found = needles.iter().filter(|needle| output.contains(*needle));
        leaks.extend(found.map(|needle| format!("{source} shows {needle}")));
    }
    assert!(leaks.is_empty(), "{leaks:#?}");

    // The rows with secrets are present and marked, not dropped.
    let count = |table: &str| {
        let hidden = format!("SELECT value FROM {table} WHERE value LIKE '%[hidden]%'");
        cells(&engine.connection, &hidden).len()
    };
    assert_eq!(count(USER_ACCESS_KEYSPACE), 1);
    assert_eq!(count(BLOB_VERSIONS_KEYSPACE), 1);
    assert_eq!(count(NODE_STATE_KEYSPACE), 1);
    let raw = "SELECT COUNT(*) FROM later_release WHERE value_hex IS NULL";
    assert_eq!(
        cells(&engine.connection, raw),
        vec![vec![Value::Integer(1)]]
    );
    drop(engine);
    assert!(stored_pairs(&path).len() > before.len());
}

// The outbox counts whole seconds, and every other time of these tables counts milliseconds.
#[test]
fn outbox_time_shown() {
    use aruna_core::document::{
        DocumentChange, DocumentChangeKind, DocumentOutboxEvent, DocumentSyncRevision,
        DocumentTarget,
    };
    use aruna_core::structs::identity::realm::RealmId;
    use aruna_core::structs::placement::record::PlacementRef;
    use aruna_ops_identity::sync::outbox::record::new_identified_record;

    let node = iroh::SecretKey::from_bytes(&[1; 32]).public();
    let target = DocumentTarget::RealmConfig {
        realm_id: RealmId::from_bytes([2; 32]),
    };
    let change = DocumentChange {
        base: None,
        current: DocumentSyncRevision {
            generation: 1,
            event_id: Ulid::nil(),
            actor: node,
            updated_at_ms: 1,
        },
        kind: DocumentChangeKind::Delete,
        placement: PlacementRef::NIL,
    };
    let event = DocumentOutboxEvent::Delete { change };
    let id = Ulid::from_parts(1_000, 1);
    let record = new_identified_record(
        id,
        node,
        target,
        Vec::new(),
        event,
        PlacementRef::NIL,
        false,
    );
    let (_temp, path) = sample_database();
    let row = postcard::to_allocvec(&record).unwrap();
    write_rows(
        &path,
        vec![(SYNC_OUTBOX_KEYSPACE.into(), b"row".to_vec(), row)],
    );
    let engine = open(&path).unwrap();
    let shown = format!("SELECT updated_at FROM {SYNC_OUTBOX_KEYSPACE}");
    assert_eq!(
        cells(&engine.connection, &shown),
        vec![vec![text("1970-01-01T00:00:01.000Z")]]
    );
}
