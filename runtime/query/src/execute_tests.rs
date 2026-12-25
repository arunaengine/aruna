//! Tests the worker's DataFusion tasks over an in-memory bucket: refused statements, inspection,
//! the inline byte cap and stored results.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::io::Write as _;

use aruna_core::query::{QueryCredential, ResultFormat};
use datafusion::arrow::array::{
    ArrayRef, Date32Array, Decimal128Array, Int64Array, RecordBatch, StringArray, StructArray,
    TimestampMicrosecondArray,
};
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use object_store::ObjectStoreExt;
use object_store::memory::InMemory;

use datafusion::arrow::ipc::reader::StreamReader;

use crate::encode::encode_all;

use super::*;

fn request(spill: &tempfile::TempDir) -> WorkerRequest {
    WorkerRequest {
        endpoint: "http://127.0.0.1:9".to_string(),
        credential: QueryCredential {
            access_key: "AQRYTEST".to_string(),
            secret: "secret".to_string(),
        },
        limits: WorkerLimits {
            memory_bytes: 64 << 20,
            resident_bytes: 1 << 30,
            spill_bytes: 64 << 20,
            spill_dir: spill.path().display().to_string(),
        },
        task: QueryTask::Inspect {
            file: input("unused.csv", FileFormat::Csv, FileCompression::None),
            offset: 0,
            rows: 0,
        },
    }
}

fn input(key: &str, format: FileFormat, compression: FileCompression) -> InputFile {
    InputFile {
        bucket: "data".to_string(),
        key: key.to_string(),
        version_id: None,
        format,
        compression,
    }
}

fn batch(ids: Vec<i64>) -> RecordBatch {
    let names: StringArray = ids.iter().map(|id| Some(format!("row {id}"))).collect();
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("name", DataType::Utf8, true),
    ]));
    let columns: Vec<ArrayRef> = vec![Arc::new(Int64Array::from(ids)), Arc::new(names)];
    RecordBatch::try_new(schema, columns).unwrap()
}

/// A worker whose bucket `data` holds a Parquet file of ids 1 to 100 and a gzipped CSV.
async fn worker(request: &WorkerRequest) -> Worker<'_> {
    let store = Arc::new(InMemory::new());
    let parquet = encode_all(
        &batch(vec![0]).schema(),
        &[batch((1..=100).collect())],
        ResultFormat::Parquet,
    );
    store
        .put(&Path::from("runs/ids.parquet"), parquet.unwrap().into())
        .await
        .unwrap();
    let mut gzip = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::fast());
    gzip.write_all(b"id,name\n7,seven\n8,eight\n").unwrap();
    let csv = gzip.finish().unwrap();
    store
        .put(&Path::from("runs/more.csv.gz"), csv.into())
        .await
        .unwrap();
    let workbook = crate::xlsx::write_all(&batch(vec![0]).schema(), &[batch(vec![4, 5, 6])]);
    store
        .put(&Path::from("runs/sheet.xlsx"), workbook.unwrap().into())
        .await
        .unwrap();
    let ipc = encode_all(
        &batch(vec![0]).schema(),
        &[batch(vec![9])],
        ResultFormat::ArrowIpc,
    );
    store
        .put(&Path::from("runs/ids.arrow"), ipc.unwrap().into())
        .await
        .unwrap();
    let worker = Worker::new(request).unwrap();
    worker.bind("data", store);
    worker
}

#[tokio::test]
async fn reads_workbook_files() {
    // A workbook is read from its first sheet with cells; an Arrow IPC file by its footer.
    let spill = tempfile::tempdir().unwrap();
    let request = request(&spill);
    let worker = worker(&request).await;
    let table = |alias: &str, key: &str, format| InputTable {
        alias: alias.to_string(),
        files: vec![input(key, format, FileCompression::None)],
        iceberg: None,
    };
    let tables = vec![
        table("sheet", "runs/sheet.xlsx", FileFormat::Xlsx),
        table("arrow", "runs/ids.arrow", FileFormat::ArrowIpc),
    ];
    let statement = "SELECT id FROM sheet UNION ALL SELECT id FROM arrow ORDER BY id";
    let answer = run(&worker, &sql(statement, tables, 1 << 20, None)).await;
    let Ok(QueryOutput::Rows { data, .. }) = answer else {
        panic!("expected rows, got {answer:?}");
    };
    let rows: serde_json::Value = serde_json::from_slice(&data).unwrap();
    assert_eq!(
        rows,
        serde_json::json!([{"id": 4}, {"id": 5}, {"id": 6}, {"id": 9}])
    );
    let inspect = QueryTask::Inspect {
        file: input("runs/sheet.xlsx", FileFormat::Xlsx, FileCompression::None),
        offset: 1,
        rows: 1,
    };
    let Ok(QueryOutput::Inspected(report)) = run(&worker, &inspect).await else {
        panic!("expected a report");
    };
    assert_eq!(report.rows, [serde_json::json!({"id": 5, "name": "row 5"})]);
}

fn sql(text: &str, tables: Vec<InputTable>, cap: u64, target: Option<ResultTarget>) -> QueryTask {
    QueryTask::Sql {
        sql: text.to_string(),
        tables,
        inline_max_bytes: cap,
        format: ResultFormat::Json,
        target,
    }
}

fn ids_table() -> InputTable {
    InputTable {
        alias: "ids".to_string(),
        files: vec![input(
            "runs/ids.parquet",
            FileFormat::Parquet,
            FileCompression::None,
        )],
        iceberg: None,
    }
}

#[tokio::test]
async fn refuses_writing_statements() {
    let spill = tempfile::tempdir().unwrap();
    let request = request(&spill);
    let worker = worker(&request).await;
    for statement in [
        "CREATE EXTERNAL TABLE t STORED AS CSV LOCATION 'file:///etc/passwd'",
        "COPY (SELECT 1) TO 'file:///tmp/out.csv'",
        "INSERT INTO ids VALUES (1, 'x')",
        "SET datafusion.execution.batch_size = 1",
        "SELECT * FROM 'file:///etc/passwd'",
        "SELECT 1; SELECT 2",
    ] {
        let task = sql(statement, vec![ids_table()], 1 << 20, None);
        let refused = run(&worker, &task).await;
        assert!(
            matches!(refused, Err(QueryError::Refused(_))),
            "{statement}: {refused:?}"
        );
    }
}

#[tokio::test]
async fn inspects_parquet_file() {
    let spill = tempfile::tempdir().unwrap();
    let request = request(&spill);
    let worker = worker(&request).await;
    let task = QueryTask::Inspect {
        file: input(
            "runs/ids.parquet",
            FileFormat::Parquet,
            FileCompression::None,
        ),
        offset: 10,
        rows: 2,
    };

    let Ok(QueryOutput::Inspected(report)) = run(&worker, &task).await else {
        panic!("expected a report")
    };

    assert_eq!(report.row_count, Some(100));
    assert_eq!(report.columns[0].name, "id");
    let stats = &report.row_groups[0].columns[0];
    assert_eq!(
        (stats.min.as_deref(), stats.max.as_deref()),
        (Some("1"), Some("100"))
    );
    assert_eq!(report.rows.len(), 2);
    assert_eq!(report.rows[0]["id"], 11);
}

#[tokio::test]
async fn joins_compressed_csv() {
    let spill = tempfile::tempdir().unwrap();
    let request = request(&spill);
    let worker = worker(&request).await;
    let more = InputTable {
        alias: "more".to_string(),
        files: vec![input(
            "runs/more.csv.gz",
            FileFormat::Csv,
            FileCompression::Gzip,
        )],
        iceberg: None,
    };
    let text = "SELECT ids.id, more.name FROM ids JOIN more ON ids.id = more.id ORDER BY ids.id";

    let answer = run(&worker, &sql(text, vec![ids_table(), more], 1 << 20, None)).await;

    let Ok(QueryOutput::Rows {
        data,
        row_count,
        truncated,
        ..
    }) = answer
    else {
        panic!("expected rows, got {answer:?}")
    };
    let rows: serde_json::Value = serde_json::from_slice(&data).unwrap();
    assert_eq!((row_count, truncated), (2, false));
    assert_eq!(rows[1]["name"], "eight");
}

#[tokio::test]
async fn counts_late_values() {
    // The first file names the types of the whole table; a column it leaves empty is still read.
    let spill = tempfile::tempdir().unwrap();
    let request = request(&spill);
    let worker = worker(&request).await;
    let store = worker.store("data").unwrap();
    let mut files = Vec::new();
    for (key, text) in [
        ("runs/a.csv", "id,note\n1,\n2,\n"),
        ("runs/b.csv", "id,note\n3,late\n4,\n"),
    ] {
        store.put(&Path::from(key), text.into()).await.unwrap();
        files.push(input(key, FileFormat::Csv, FileCompression::None));
    }
    let table = InputTable {
        alias: "notes".to_string(),
        files,
        iceberg: None,
    };
    let text = "SELECT count(*) AS n, count(note) AS filled, max(note) AS note FROM notes";

    let answer = run(&worker, &sql(text, vec![table], 1 << 20, None)).await;

    let Ok(QueryOutput::Rows { data, .. }) = answer else {
        panic!("expected rows, got {answer:?}")
    };
    let rows: serde_json::Value = serde_json::from_slice(&data).unwrap();
    assert_eq!(
        rows,
        serde_json::json!([{"n": 4, "filled": 1, "note": "late"}])
    );
}

#[tokio::test]
async fn inline_cap_truncates() {
    // The answer never passes the cap, so the node decides the response before any header.
    let spill = tempfile::tempdir().unwrap();
    let request = request(&spill);
    // Arrow IPC spends a few hundred bytes on its schema and batch framing.
    for (format, cap) in [(ResultFormat::Json, 600), (ResultFormat::ArrowIpc, 1500)] {
        let worker = worker(&request).await;
        let task = QueryTask::Sql {
            sql: "SELECT * FROM ids ORDER BY id".to_string(),
            tables: vec![ids_table()],
            inline_max_bytes: cap,
            format,
            target: None,
        };

        let answer = run(&worker, &task).await;

        let Ok(QueryOutput::Rows {
            data,
            row_count,
            truncated,
            ..
        }) = answer
        else {
            panic!("expected rows, got {answer:?}")
        };
        assert!(
            truncated && row_count > 0 && row_count < 100,
            "{format:?} {row_count}"
        );
        assert!(data.len() as u64 <= cap, "{format:?} {}", data.len());
    }
}

const FORMATS: [ResultFormat; 6] = [
    ResultFormat::Json,
    ResultFormat::ArrowIpc,
    ResultFormat::Csv,
    ResultFormat::Tsv,
    ResultFormat::Parquet,
    ResultFormat::Xlsx,
];

/// The rows an encoded inline answer holds, read back in its format.
fn decoded_rows(format: ResultFormat, data: &[u8]) -> usize {
    match format {
        ResultFormat::Json => serde_json::from_slice::<Vec<serde_json::Value>>(data)
            .unwrap()
            .len(),
        ResultFormat::ArrowIpc => {
            let reader = StreamReader::try_new(std::io::Cursor::new(data), None).unwrap();
            reader.map(|batch| batch.unwrap().num_rows()).sum()
        }
        ResultFormat::Csv | ResultFormat::Tsv => data.iter().filter(|b| **b == b'\n').count() - 1,
        ResultFormat::Parquet => {
            let bytes = bytes::Bytes::copy_from_slice(data);
            let reader =
                datafusion::parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(
                    bytes,
                );
            reader
                .unwrap()
                .build()
                .unwrap()
                .map(|batch| batch.unwrap().num_rows())
                .sum()
        }
        ResultFormat::Xlsx => crate::xlsx::read(data, None, true)
            .unwrap()
            .batch
            .num_rows(),
    }
}

#[tokio::test]
async fn files_fit_caps() {
    // Every inline format holds all rows under a large cap; one byte less keeps a whole,
    // readable file of fewer rows, never one cut short.
    let spill = tempfile::tempdir().unwrap();
    let request = request(&spill);
    for format in FORMATS {
        let request = &request;
        let answer = |cap: u64| async move {
            let worker = worker(request).await;
            let task = QueryTask::Sql {
                sql: "SELECT * FROM ids ORDER BY id".to_string(),
                tables: vec![ids_table()],
                inline_max_bytes: cap,
                format,
                target: None,
            };
            match run(&worker, &task).await {
                Ok(QueryOutput::Rows {
                    data,
                    row_count,
                    truncated,
                    ..
                }) => (data, row_count, truncated),
                other => panic!("expected rows, got {other:?}"),
            }
        };
        let (full, rows, truncated) = answer(64 << 20).await;
        assert_eq!((rows, truncated), (100, false), "{format:?}");
        assert_eq!(decoded_rows(format, &full), 100, "{format:?}");
        let cap = full.len() as u64 - 1;
        let (data, rows, truncated) = answer(cap).await;
        assert!(truncated && rows > 0 && rows < 100, "{format:?} {rows}");
        assert!(data.len() as u64 <= cap, "{format:?}");
        assert_eq!(decoded_rows(format, &data) as u64, rows, "{format:?}");
    }
    let tsv = encode_all(
        &batch(vec![1]).schema(),
        &[batch(vec![1])],
        ResultFormat::Tsv,
    );
    assert_eq!(tsv.unwrap(), b"id\tname\n1\trow 1\n");
}

#[tokio::test]
async fn limits_empty_framing() {
    let spill = tempfile::tempdir().unwrap();
    let request = request(&spill);
    for format in FORMATS {
        let worker = worker(&request).await;
        let task = QueryTask::Sql {
            sql: "SELECT * FROM ids WHERE FALSE".to_string(),
            tables: vec![ids_table()],
            inline_max_bytes: 1,
            format,
            target: None,
        };
        assert!(matches!(
            run(&worker, &task).await,
            Err(QueryError::InlineTooLarge { minimum, cap: 1 }) if minimum > 1
        ));
    }
}

#[tokio::test]
async fn stores_whole_result() {
    let spill = tempfile::tempdir().unwrap();
    let request = request(&spill);
    let worker = worker(&request).await;
    let target = ResultTarget {
        bucket: "data".to_string(),
        key: "_query_results/q.parquet".to_string(),
        format: ResultFormat::Parquet,
    };

    let answer = run(
        &worker,
        &sql("SELECT * FROM ids", vec![ids_table()], 10, Some(target)),
    )
    .await;

    let Ok(QueryOutput::Stored { row_count, .. }) = answer else {
        panic!("expected a stored result, got {answer:?}")
    };
    assert_eq!(row_count, 100);
    let check = sql(
        "SELECT count(*) AS n FROM stored",
        vec![InputTable {
            alias: "stored".to_string(),
            files: vec![input(
                "_query_results/q.parquet",
                FileFormat::Parquet,
                FileCompression::None,
            )],
            iceberg: None,
        }],
        1 << 20,
        None,
    );
    let Ok(QueryOutput::Rows { data, .. }) = run(&worker, &check).await else {
        panic!("expected rows")
    };
    let rows: serde_json::Value = serde_json::from_slice(&data).unwrap();
    assert_eq!(rows[0]["n"], 100);
}

#[tokio::test]
async fn streams_large_result() {
    // Past the upload buffer the result goes up as a multipart upload, never whole in memory.
    let spill = tempfile::tempdir().unwrap();
    let request = request(&spill);
    let worker = worker(&request).await;
    let target = ResultTarget {
        bucket: "data".to_string(),
        key: "_query_results/large.csv".to_string(),
        format: ResultFormat::Csv,
    };
    let text = "SELECT value, value * 2 AS twice FROM generate_series(1, 2000000)";

    let answer = run(&worker, &sql(text, Vec::new(), 10, Some(target))).await;

    let Ok(QueryOutput::Stored {
        row_count, bytes, ..
    }) = answer
    else {
        panic!("expected a stored result, got {answer:?}")
    };
    assert_eq!(row_count, 2_000_000);
    assert!(bytes > 20 << 20, "{bytes}");
    let store = worker.store("data").unwrap();
    let meta = store
        .head(&Path::from("_query_results/large.csv"))
        .await
        .unwrap();
    assert_eq!(meta.size, bytes);
}

#[tokio::test]
async fn partial_reads_fail() {
    // A table of two files of which one cannot be read fails the whole query with no rows, as a
    // read refused by policy or by a missing object key does through the loopback listener.
    let spill = tempfile::tempdir().unwrap();
    let request = request(&spill);
    let worker = worker(&request).await;
    let mut table = ids_table();
    let refused = input(
        "runs/refused.parquet",
        FileFormat::Parquet,
        FileCompression::None,
    );
    table.files.push(refused);
    let answer = run(
        &worker,
        &sql("SELECT id FROM ids", vec![table], 1 << 20, None),
    )
    .await;
    assert!(
        matches!(answer, Err(QueryError::Failed(_) | QueryError::Refused(_))),
        "{answer:?}"
    );
}

/// Splits files of any size into parts, as the engine splits those from 10 MiB on.
fn split_files(worker: &Worker<'_>) {
    let state = worker.context.state_ref();
    let mut state = state.write();
    let options = state.config_mut().options_mut();
    options.execution.target_partitions = 4;
    options.optimizer.repartition_file_min_size = 0;
}

/// Stores `files` as they are named and binds them to `alias` as one table of `format`.
async fn text_table(
    worker: &Worker<'_>,
    alias: &str,
    format: FileFormat,
    files: &[(&str, &str)],
) -> InputTable {
    let store = worker.store("data").unwrap();
    for (key, text) in files {
        let path = Path::parse(key).unwrap();
        store.put(&path, text.to_string().into()).await.unwrap();
    }
    InputTable {
        alias: alias.to_string(),
        files: (files.iter())
            .map(|(key, _)| input(key, format, FileCompression::None))
            .collect(),
        iceberg: None,
    }
}

/// The JSON rows of `text` as the node reads them, after the names of the columns.
async fn json_rows(
    worker: &Worker<'_>,
    text: &str,
    tables: Vec<InputTable>,
) -> (Vec<String>, serde_json::Value) {
    let answer = run(worker, &sql(text, tables, 1 << 20, None)).await;
    let Ok(QueryOutput::Rows { columns, data, .. }) = answer else {
        panic!("expected rows, got {answer:?}")
    };
    let names = columns.into_iter().map(|column| column.name).collect();
    (names, serde_json::from_slice(&data).unwrap())
}

const SPECIAL_KEY: &str = "runs/Übersicht [50%~#1].parquet";

#[tokio::test]
async fn reads_special_keys() {
    let spill = tempfile::tempdir().unwrap();
    let request = request(&spill);
    let worker = worker(&request).await;
    let rows = [batch(vec![1, 2])];
    let file = encode_all(&rows[0].schema(), &rows, ResultFormat::Parquet).unwrap();
    let store = worker.store("data").unwrap();
    let path = Path::parse(SPECIAL_KEY).unwrap();
    store.put(&path, file.into()).await.unwrap();
    let task = QueryTask::Inspect {
        file: input(SPECIAL_KEY, FileFormat::Parquet, FileCompression::None),
        offset: 1,
        rows: 1,
    };

    let answer = run(&worker, &task).await;

    let Ok(QueryOutput::Inspected(report)) = answer else {
        panic!("expected a report, got {answer:?}")
    };
    assert_eq!(report.row_count, Some(2));
    assert_eq!(report.rows, [serde_json::json!({"id": 2, "name": "row 2"})]);
}

#[tokio::test]
async fn stores_special_keys() {
    let spill = tempfile::tempdir().unwrap();
    let request = request(&spill);
    let worker = worker(&request).await;
    let target = ResultTarget {
        bucket: "data".to_string(),
        key: SPECIAL_KEY.to_string(),
        format: ResultFormat::Parquet,
    };
    let task = sql("SELECT * FROM ids", vec![ids_table()], 10, Some(target));

    let answer = run(&worker, &task).await;

    assert!(
        matches!(answer, Ok(QueryOutput::Stored { .. })),
        "{answer:?}"
    );
    let store = worker.store("data").unwrap();
    let stored = store.head(&Path::parse(SPECIAL_KEY).unwrap()).await;
    assert!(stored.is_ok(), "{stored:?}");
}

#[tokio::test]
async fn inspects_in_order() {
    let spill = tempfile::tempdir().unwrap();
    let request = request(&spill);
    let worker = worker(&request).await;
    split_files(&worker);
    let lines: String = (0..100_000)
        .map(|id| format!("{{\"id\":{id}}}\n"))
        .collect();
    let files = [("runs/long.jsonl", lines.as_str())];
    let table = text_table(&worker, "long", FileFormat::JsonLines, &files).await;
    let task = QueryTask::Inspect {
        file: table.files[0].clone(),
        offset: 90_000,
        rows: 3,
    };

    let answer = run(&worker, &task).await;

    let Ok(QueryOutput::Inspected(report)) = answer else {
        panic!("expected a report, got {answer:?}")
    };
    let expected = [90_000, 90_001, 90_002].map(|id| serde_json::json!({ "id": id }));
    assert_eq!(report.rows, expected);
}

#[tokio::test]
async fn counts_multiline_records() {
    // A line end inside a quoted cell ends no record, so the file is never cut there.
    let spill = tempfile::tempdir().unwrap();
    let request = request(&spill);
    let worker = worker(&request).await;
    split_files(&worker);
    let records = (0..2000).map(|id| format!("{id},\"first\nsecond, {id}\nthird\"\n"));
    let text = format!("id,note\n{}", records.collect::<String>());
    let files = [("runs/notes.csv", text.as_str())];
    let table = text_table(&worker, "notes", FileFormat::Csv, &files).await;

    let text = "SELECT count(*) AS n, max(id) AS last FROM notes";
    let (_, rows) = json_rows(&worker, text, vec![table]).await;

    assert_eq!(rows, serde_json::json!([{"n": 2000, "last": 1999}]));
}

#[tokio::test]
async fn reads_cut_cells() {
    // Unpacked text arrives in pieces of 4096 bytes, and the first one ends inside the cell.
    let spill = tempfile::tempdir().unwrap();
    let request = request(&spill);
    let worker = worker(&request).await;
    let text = format!("id,note\n1,\"{}\nsecond\"\n", "a".repeat(4084));
    let mut gzip = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::fast());
    gzip.write_all(text.as_bytes()).unwrap();
    let store = worker.store("data").unwrap();
    let files = [
        ("cut/1.csv.gz", gzip.finish().unwrap()),
        ("cut/empty.csv.gz", Vec::new()),
    ];
    let mut table = text_table(&worker, "cut", FileFormat::Csv, &[]).await;
    for (key, file) in files {
        store.put(&Path::from(key), file.into()).await.unwrap();
        table
            .files
            .push(input(key, FileFormat::Csv, FileCompression::Gzip));
    }

    let text = "SELECT id, length(note) AS size FROM cut";
    let (_, rows) = json_rows(&worker, text, vec![table]).await;

    assert_eq!(rows, serde_json::json!([{"id": 1, "size": 4091}]));
}

#[tokio::test]
async fn skips_empty_files() {
    // The columns come from the first file that has rows.
    let spill = tempfile::tempdir().unwrap();
    let request = request(&spill);
    let worker = worker(&request).await;
    let files = [
        ("part/1.csv", ""),
        ("part/2.csv", "a,b\n"),
        ("part/3.csv", "a,b\n1,2\n"),
    ];
    let table = text_table(&worker, "part", FileFormat::Csv, &files).await;

    let (_, rows) = json_rows(&worker, "SELECT a, b FROM part", vec![table]).await;

    assert_eq!(rows, serde_json::json!([{"a": 1, "b": 2}]));
}

#[tokio::test]
async fn keeps_late_values() {
    // The types come from the first 1000 rows, where the second column has no value yet.
    let spill = tempfile::tempdir().unwrap();
    let request = request(&spill);
    let worker = worker(&request).await;
    let text = format!("id,note\n{}2,late\n", "1,\n".repeat(1000));
    let table = text_table(&worker, "rare", FileFormat::Csv, &[("rare/1.csv", &text)]).await;

    let text = "SELECT note FROM rare WHERE id = 2";
    let (_, rows) = json_rows(&worker, text, vec![table]).await;

    assert_eq!(rows, serde_json::json!([{"note": "late"}]));
}

#[tokio::test]
async fn counts_empty_columns() {
    // A column that is empty in the whole table takes part in a calculation.
    let spill = tempfile::tempdir().unwrap();
    let request = request(&spill);
    let worker = worker(&request).await;
    let row = [("sale/1.csv", "price,discount\n10,\n")];
    let headers = [
        ("none/1.csv", "price,discount\n"),
        ("none/2.csv", "price,discount\n"),
    ];
    let tables = vec![
        text_table(&worker, "sale", FileFormat::Csv, &row).await,
        text_table(&worker, "none", FileFormat::Csv, &headers).await,
    ];

    let text = "SELECT COALESCE(price - discount, price) AS net FROM sale \
        UNION ALL SELECT price - discount FROM none";
    let (_, rows) = json_rows(&worker, text, tables).await;

    assert_eq!(rows, serde_json::json!([{"net": 10}]));
}

#[tokio::test]
async fn refuses_other_headers() {
    // CSV is read by position, so a file with its columns in another order would swap values.
    let spill = tempfile::tempdir().unwrap();
    let request = request(&spill);
    let worker = worker(&request).await;
    let same = [
        ("same/1.csv", "a,b\n1,2\n"),
        ("same/2.csv", ""),
        ("same/3.csv", "a,b\n3,4\n"),
    ];
    let table = text_table(&worker, "same", FileFormat::Csv, &same).await;
    let (_, rows) = json_rows(&worker, "SELECT a, b FROM same ORDER BY a", vec![table]).await;
    assert_eq!(
        rows,
        serde_json::json!([{"a": 1, "b": 2}, {"a": 3, "b": 4}])
    );
    let other = [("other/1.csv", "a,b\n1,2\n"), ("other/2.csv", "b,a\n2,1\n")];
    let table = text_table(&worker, "other", FileFormat::Csv, &other).await;

    let answer = run(
        &worker,
        &sql("SELECT a FROM other", vec![table], 1 << 20, None),
    )
    .await;

    assert!(
        matches!(&answer, Err(QueryError::Refused(reason)) if reason.contains("other/2.csv")),
        "{answer:?}"
    );
}

#[tokio::test]
async fn keeps_decimal_digits() {
    // The node reads the rows into general JSON values, whose fractions are 64-bit floats.
    let spill = tempfile::tempdir().unwrap();
    let request = request(&spill);
    let worker = worker(&request).await;
    let text = "SELECT CAST('-12345678901234567890.12' AS DECIMAL(38,2)) AS large, \
                CAST('12.50' AS DECIMAL(38,18)) AS small, \
                make_array(CAST('0.1234567890123456' AS DECIMAL(38,20))) AS nested, \
                CAST('1000000000000010.00' AS DECIMAL(18,2)) AS round, \
                CAST('0.0000000000000000000000007' AS DECIMAL(38,25)) AS tiny, \
                CAST('120.00' AS DECIMAL(18,2)) AS whole, \
                CAST(NULL AS DECIMAL(38,2)) AS missing";

    let (_, rows) = json_rows(&worker, text, Vec::new()).await;

    let expected = serde_json::json!([{
        "large": "-12345678901234567890.12",
        "small": 12.5,
        "nested": ["0.12345678901234560000"],
        "round": "1000000000000010.00",
        "tiny": "0.0000000000000000000000007",
        "whole": 120
    }]);
    assert_eq!(rows, expected);
}

#[tokio::test]
async fn keeps_repeated_columns() {
    // A JSON object holds one value per name, so a second `id` needs a name of its own.
    let spill = tempfile::tempdir().unwrap();
    let request = request(&spill);
    let worker = worker(&request).await;
    let text = "SELECT x.id, y.id FROM ids x JOIN ids y ON x.id + 1 = y.id ORDER BY x.id LIMIT 1";

    let (names, rows) = json_rows(&worker, text, vec![ids_table()]).await;

    assert_eq!(names, ["id", "id_2"]);
    assert_eq!(rows, serde_json::json!([{"id": 1, "id_2": 2}]));

    // A name that a column has already goes to no other column.
    let text = "SELECT x.id, y.id, 99 AS id_2, 7 AS \" n\" FROM ids x JOIN ids y \
                ON x.id + 1 = y.id ORDER BY x.id LIMIT 1";
    let (names, rows) = json_rows(&worker, text, Vec::new()).await;
    assert_eq!(names, ["id", "id_3", "id_2", " n"]);
    assert_eq!(
        rows,
        serde_json::json!([{"id": 1, "id_3": 2, "id_2": 99, " n": 7}])
    );
}

#[tokio::test]
async fn stores_empty_text() {
    // A stored text result without rows still names its columns.
    for (format, header) in [
        (ResultFormat::Csv, "id,name\n"),
        (ResultFormat::Tsv, "id\tname\n"),
    ] {
        let spill = tempfile::tempdir().unwrap();
        let request = request(&spill);
        let worker = worker(&request).await;
        let key = "_query_results/empty";
        let target = ResultTarget {
            bucket: "data".to_string(),
            key: key.to_string(),
            format,
        };
        let task = sql(
            "SELECT id, name FROM ids WHERE false",
            vec![ids_table()],
            10,
            Some(target),
        );
        let answer = run(&worker, &task).await;
        let Ok(QueryOutput::Stored {
            row_count, bytes, ..
        }) = answer
        else {
            panic!("expected a stored result, got {answer:?}");
        };
        assert_eq!((row_count, bytes), (0, header.len() as u64));
        let store = worker.store("data").unwrap();
        let stored = store
            .get(&Path::from(key))
            .await
            .unwrap()
            .bytes()
            .await
            .unwrap();
        assert_eq!(stored.as_ref(), header.as_bytes());
    }
}

#[tokio::test]
async fn formats_typed_stats() {
    // Bounds read as in the rows, never as the number Parquet keeps inside, also in a struct.
    let spill = tempfile::tempdir().unwrap();
    let request = request(&spill);
    let worker = worker(&request).await;
    let days: ArrayRef = Arc::new(Date32Array::from(vec![19_723, 19_724]));
    let amounts = Decimal128Array::from(vec![1234, 5678]);
    let amounts = amounts.with_precision_and_scale(10, 2).unwrap();
    let times: ArrayRef = Arc::new(TimestampMicrosecondArray::from(vec![0, 1_500_000]));
    let runs = StructArray::try_from(vec![("at", times)]).unwrap();
    let batch = RecordBatch::try_from_iter([
        ("day", days),
        ("amount", Arc::new(amounts)),
        ("run", Arc::new(runs)),
    ]);
    let batch = batch.unwrap();
    let file = encode_all(&batch.schema(), &[batch], ResultFormat::Parquet).unwrap();
    let store = worker.store("data").unwrap();
    let path = Path::from("runs/typed.parquet");
    store.put(&path, file.into()).await.unwrap();
    let task = QueryTask::Inspect {
        file: input(path.as_ref(), FileFormat::Parquet, FileCompression::None),
        offset: 0,
        rows: 1,
    };

    let Ok(QueryOutput::Inspected(report)) = run(&worker, &task).await else {
        panic!("expected a report")
    };

    let stats = report.row_groups[0].columns.iter();
    let bounds: Vec<_> = stats
        .map(|stats| (stats.min.as_deref(), stats.max.as_deref()))
        .collect();
    assert_eq!(
        bounds,
        [
            (Some("2024-01-01"), Some("2024-01-02")),
            (Some("12.34"), Some("56.78")),
            (Some("1970-01-01T00:00:00"), Some("1970-01-01T00:00:01.500")),
        ]
    );
    assert_eq!(report.rows[0]["day"], "2024-01-01");
}
