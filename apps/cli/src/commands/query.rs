//! Inspects tabular files and runs read-only SQL on the node that holds the bucket, and copies a
//! stored result down.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::BTreeMap;

use reqwest::Method;
use serde_json::{Value, json};

use super::Context;
use crate::args::{CopyArgs, QueryArgs};
use crate::error::CliError;
use crate::remote::{self, RemotePath};

pub async fn inspect(
    context: &mut Context<'_>,
    path: &str,
    offset: u64,
    rows: u64,
) -> Result<(), CliError> {
    let api = context.api()?;
    let target = RemotePath::parse(path)?;
    if target.key.is_empty() {
        return Err(CliError::usage(format!(
            "{path} names no file; write bucket/key"
        )));
    }
    let (_, node_api) = remote::locate(&api, &target.bucket, context.node.as_deref()).await?;
    let query = [
        ("key", target.key.clone()),
        ("offset", offset.to_string()),
        ("rows", rows.to_string()),
    ];
    let path = format!("data/buckets/{}/objects/inspect", target.bucket);
    let report: Value = node_api.get(&path, &query).await?;
    if context.out.json {
        return context.out.json(&report);
    }
    let count = report["row_count"]
        .as_u64()
        .map_or("unknown".to_string(), |n| n.to_string());
    context.out.line(format!(
        "{} ({}), {count} rows",
        report["format"].as_str().unwrap_or_default(),
        report["compression"].as_str().unwrap_or_default()
    ))?;
    let columns = (report["columns"].as_array().into_iter().flatten())
        .map(|column| {
            vec![
                column["name"].as_str().unwrap_or_default().to_string(),
                column["data_type"].as_str().unwrap_or_default().to_string(),
            ]
        })
        .collect();
    context
        .out
        .listing(&report["columns"], &["COLUMN", "TYPE"], columns)?;
    print_rows(context, &report["rows"])
}

/// A table argument as the request names it: `name=key` or `name=prefix/:format`.
fn table_source(argument: &str) -> Result<(String, Value), CliError> {
    let (name, source) = argument.split_once('=').ok_or_else(|| {
        CliError::usage(format!("{argument} is not name=key or name=prefix/:format"))
    })?;
    let source = match source.rsplit_once("/:") {
        Some((prefix, format)) => json!({ "prefix": format!("{prefix}/"), "format": format }),
        None => json!({ "key": source }),
    };
    Ok((name.to_string(), source))
}

pub async fn query(context: &mut Context<'_>, args: QueryArgs) -> Result<(), CliError> {
    let api = context.api()?;
    let tables = (args.tables.iter())
        .map(|argument| table_source(argument))
        .collect::<Result<BTreeMap<_, _>, _>>()?;
    let mut body = json!({ "sql": args.sql, "tables": tables });
    if let Some(output) = &args.output {
        let target = RemotePath::parse(output)?;
        let mut output = json!({ "bucket": target.bucket, "format": args.output_format });
        if !target.key.is_empty() {
            output["key"] = json!(target.key);
        }
        if args.keep {
            output["expires_in_seconds"] = Value::Null;
        }
        body["output"] = output;
    }
    let (placement, node_api) = remote::locate(&api, &args.bucket, context.node.as_deref()).await?;
    let path = format!("data/buckets/{}/sql", args.bucket);
    let mut answer: Value = node_api.send(Method::POST, &path, &body).await?;
    if let (Some(download), Some(bucket), Some(key)) = (
        args.download,
        answer["bucket"].as_str(),
        answer["key"].as_str(),
    ) {
        // The result lies on the node that ran the query, and never on this computer.
        let copy = CopyArgs {
            source: format!("s3://{bucket}/{key}"),
            target: download,
            part_size: 64,
        };
        let copied = super::copy::copy_file(context, copy, Some(&placement.node_id)).await?;
        match context.out.json {
            true => answer["download"] = serde_json::to_value(&copied)?,
            false => super::copy::print_copied(context, &copied)?,
        }
    }
    if context.out.json {
        return context.out.json(&answer);
    }
    if let Some(key) = answer["key"].as_str() {
        return context.out.line(format!(
            "Stored {} rows at {}/{key} ({} bytes).",
            answer["row_count"],
            answer["bucket"].as_str().unwrap_or_default(),
            answer["bytes"]
        ));
    }
    print_rows(context, &answer["rows"])?;
    if answer["truncated"].as_bool() == Some(true) {
        eprintln!(
            "warning: the result was cut at the inline limit; use --output to store all rows"
        );
    }
    Ok(())
}

/// Rows of JSON objects as a table, columns in the order of the first row.
fn print_rows(context: &mut Context<'_>, rows: &Value) -> Result<(), CliError> {
    let rows = rows.as_array().cloned().unwrap_or_default();
    let Some(first) = rows.first().and_then(Value::as_object) else {
        return context.out.line("No rows.");
    };
    let names: Vec<String> = first.keys().cloned().collect();
    let cells = (rows.iter())
        .map(|row| {
            (names.iter())
                .map(|name| match &row[name] {
                    Value::String(text) => text.clone(),
                    Value::Null => String::new(),
                    other => other.to_string(),
                })
                .collect()
        })
        .collect();
    let headers: Vec<&str> = names.iter().map(String::as_str).collect();
    context.out.listing(&rows, &headers, cells)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tables_parse_sources() {
        let (name, key) = table_source("ids=runs/ids.parquet").unwrap();
        assert_eq!(
            (name.as_str(), key),
            ("ids", json!({ "key": "runs/ids.parquet" }))
        );
        let (_, prefix) = table_source("samples=runs/2026/:csv").unwrap();
        assert_eq!(prefix, json!({ "prefix": "runs/2026/", "format": "csv" }));
        assert!(table_source("no-equals").is_err());
    }
}
