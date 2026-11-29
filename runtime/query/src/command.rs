//! The `aruna query-job` command a compute job runs: `--version` answers the build and job
//! protocol for the node's handshake, `<spec.json>` runs the job and prints what it wrote.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::sync::Arc;

use object_store::ObjectStore;
use object_store::aws::AmazonS3Builder;
use object_store::local::LocalFileSystem;
use serde_json::json;

use crate::frames::BUILD_ID;
use crate::job::{JOB_PROTOCOL, JobSpec, run_job};

/// The argument a job's container runs the node binary with.
pub const JOB_COMMAND: &str = "query-job";
/// Where the job finds its staged inputs: a folder, or `s3://<bucket>` with AWS variables.
pub const INPUTS_VARIABLE: &str = "ARUNA_QUERY_INPUTS";
/// Where the job writes its files, in the same forms.
pub const OUTPUT_VARIABLE: &str = "ARUNA_QUERY_OUTPUT";

const EXIT_USAGE: i32 = 2;
const EXIT_FAILED: i32 = 1;

/// The store `location` names: a local folder, or a bucket of the S3 endpoint the environment
/// names, so `Files` and `DirectS3` jobs read the same staged layout.
fn store(location: &str) -> Result<Arc<dyn ObjectStore>, String> {
    match location.strip_prefix("s3://") {
        Some(bucket) => {
            let store = AmazonS3Builder::from_env().with_bucket_name(bucket).build();
            Ok(Arc::new(store.map_err(|error| error.to_string())?))
        }
        None => {
            let local = LocalFileSystem::new_with_prefix(location);
            Ok(Arc::new(local.map_err(|error| error.to_string())?))
        }
    }
}

/// Runs the command with `args` after the command name; returns the exit code.
pub fn run(args: &[String]) -> i32 {
    match args.first().map(String::as_str) {
        Some("--version") => {
            println!("{}", json!({ "build": BUILD_ID, "protocol": JOB_PROTOCOL }));
            0
        }
        Some(spec) => match run_spec(spec) {
            Ok(written) => {
                println!("{written}");
                0
            }
            Err(error) => {
                eprintln!("aruna query-job: {error}");
                EXIT_FAILED
            }
        },
        None => {
            eprintln!("usage: aruna query-job --version | <spec.json>");
            EXIT_USAGE
        }
    }
}

fn run_spec(path: &str) -> Result<serde_json::Value, String> {
    let spec = std::fs::read(path).map_err(|error| format!("{path}: {error}"))?;
    let spec: JobSpec = serde_json::from_slice(&spec).map_err(|error| error.to_string())?;
    let variable = |name: &str| std::env::var(name).map_err(|_| format!("{name} is not set"));
    let inputs = store(&variable(INPUTS_VARIABLE)?)?;
    let output = store(&variable(OUTPUT_VARIABLE)?)?;
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build();
    let runtime = runtime.map_err(|error| error.to_string())?;
    let written = runtime.block_on(run_job(&spec, inputs, output));
    let written = written.map_err(|error| error.to_string())?;
    serde_json::to_value(written).map_err(|error| error.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn usage_refused() {
        assert_eq!(run(&[]), EXIT_USAGE);
        assert_eq!(run(&["--version".to_string()]), 0);
        assert_eq!(run(&["/no/such/spec.json".to_string()]), EXIT_FAILED);
    }
}
