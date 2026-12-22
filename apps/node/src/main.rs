//! Process entry: installs the crypto provider, dispatches helpers and the applet gateway, and
//! runs the node.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

// The tracked recovery child overflows the default query depth in a fresh build.
#![recursion_limit = "256"]

#[cfg(test)]
use aruna::application::ProcessOutcome;
use aruna::application::run_node;
use aruna::default_env;
use aruna::startup::layout::LayoutRefused;
use aruna::telemetry::{init_tracing, log_panics, shutdown_tracing};
use aruna_config::settings::{ProcessEnv, extra_ca_env, unknown_env};
use aruna_gateway::settings::Settings;
use tracing::warn;

/// Process entry. Prerequisites and helper dispatch happen before the node
/// runtime exists, so a helper exit never starts the node.
fn main() {
    // Both ring and aws-lc-rs are in the graph; rustls needs one picked before any TLS init.
    // rustls deprecates ring only for lacking post-quantum key exchange; Aruna keeps ring.
    #[allow(deprecated)]
    rustls::crypto::ring::default_provider()
        .install_default()
        .expect("install rustls ring crypto provider");
    if std::env::args().nth(1).as_deref() == Some("applet-gateway") {
        std::process::exit(run_gateway());
    }
    // A query worker runs one request from its control pipe, before any node state exists.
    #[cfg(feature = "query")]
    if std::env::args().nth(1).as_deref() == Some(aruna_query::worker::WORKER_COMMAND) {
        std::process::exit(aruna_query::worker::run());
    }
    // A query job runs inside a compute job's container, from its spec file alone.
    #[cfg(feature = "query")]
    if std::env::args().nth(1).as_deref() == Some(aruna_query::command::JOB_COMMAND) {
        let args: Vec<String> = std::env::args().skip(2).collect();
        std::process::exit(aruna_query::command::run(&args));
    }
    if let Some(code) = aruna_compute::executor::dispatch_helper() {
        std::process::exit(code);
    }
    if std::env::args().nth(1).as_deref() == Some("--git-hook")
        || std::env::args_os().next().is_some_and(|path| {
            std::path::Path::new(&path)
                .file_name()
                .is_some_and(|name| name == "pre-receive")
        })
    {
        let result = run_hook();
        if let Err(error) = &result {
            // Git relays hook stderr to the pushing client as its rejection reason.
            eprintln!("aruna: {error}");
        }
        std::process::exit(if result.is_ok() { 0 } else { 1 });
    }
    start_runtime();
}

/// The Git hook mode: checks one push. Git started it from the node, whose settings it inherits.
fn run_hook() -> std::io::Result<()> {
    let roots =
        extra_ca_env(&ProcessEnv).map_err(|error| std::io::Error::other(error.to_string()))?;
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?
        .block_on(aruna_blob::receive_hook::validate(&roots))
}

/// The `applet-gateway` mode: serves applet hosts in front of the nodes and never starts one.
fn run_gateway() -> i32 {
    let runtime = match tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
    {
        Ok(runtime) => runtime,
        Err(error) => {
            eprintln!("aruna: {error}");
            return 1;
        }
    };
    runtime.block_on(async {
        if let Err(error) = dotenv_optional(dotenvy::dotenv()) {
            eprintln!("aruna: {error}");
            return 1;
        }
        init_tracing();
        log_panics();
        report_unknown_env();
        let result = match gateway_settings() {
            Ok(settings) => aruna_gateway::run(settings).await.map_err(Into::into),
            Err(error) => Err(error),
        };
        shutdown_tracing();
        match result {
            Ok(()) => 0,
            Err(error) => {
                eprintln!("aruna: {error}");
                1
            }
        }
    })
}

fn gateway_settings() -> Result<Settings, Box<dyn std::error::Error>> {
    let mut settings = Settings::from_env()?;
    settings.extra_roots = extra_ca_env(&ProcessEnv)?.parsed(reqwest::Certificate::from_der)?;
    Ok(settings)
}

/// Stack of each runtime worker thread; deep node futures overflow the smaller default.
const WORKER_STACK: usize = 8 << 20;

/// Synchronous runtime entry: creates the Tokio runtime once on the node path. The node future
/// is not `Send`, so it runs on its own thread with the worker stack instead of the main thread,
/// whose stack is 1 MiB on Windows.
fn start_runtime() {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .thread_stack_size(WORKER_STACK)
        .build()
        .expect("build the node runtime");
    let node = std::thread::Builder::new()
        .stack_size(WORKER_STACK)
        .spawn(move || runtime.block_on(run_runtime()))
        .expect("start the node thread");
    if let Err(panic) = node.join() {
        std::panic::resume_unwind(panic);
    }
}

/// Runs the node and maps its outcome to the exit behavior.
async fn run_runtime() {
    dotenv_optional(dotenvy::dotenv()).expect("Failed to load .env file");
    init_tracing();
    log_panics();
    report_unknown_env();
    aruna_storage::limits::raise_open_files();

    if let Err(error) = report_default_env() {
        eprintln!("{error}");
        shutdown_tracing();
        std::process::exit(1);
    }

    let outcome = run_node().await;
    shutdown_tracing();

    match outcome {
        Ok(outcome) => {
            if let Some(failure) = outcome.failure() {
                eprintln!("{failure}");
            }
            if let Some(code) = outcome.exit_code() {
                std::process::exit(code);
            }
        }
        Err(error) => {
            eprintln!("{error}");
            // A supervisor tells a layout mismatch apart from a crash.
            let refused = error.downcast_ref::<LayoutRefused>();
            std::process::exit(refused.map_or(1, LayoutRefused::exit_code));
        }
    }
}

/// A device is started by its desktop app with the environment already set, so
/// a missing `.env` is a valid profile. A malformed one is still an error.
fn dotenv_optional(
    loaded: Result<std::path::PathBuf, dotenvy::Error>,
) -> Result<(), dotenvy::Error> {
    match loaded {
        Ok(_) => Ok(()),
        Err(error) if error.not_found() => Ok(()),
        Err(error) => Err(error),
    }
}

/// Names each `ARUNA_*` variable nothing reads, since a misspelt setting keeps its default.
fn report_unknown_env() {
    for unknown in unknown_env() {
        warn!(
            variable = %unknown.name,
            closest_known = unknown.closest,
            "Nothing reads this environment variable; check its spelling"
        );
    }
}

/// Refuses the start while a published demonstration key is in the environment,
/// unless the operator opted in; each admitted key is then named in a warning.
fn report_default_env() -> Result<(), default_env::DefaultEnvError> {
    let keys = default_env::guard(|key| std::env::var(key).ok(), std::env::args())?;
    for key in keys {
        warn!(
            key,
            "Serving with a published demonstration key, admitted by {}",
            default_env::OVERRIDE_FLAG
        );
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn dotenv_allows_missing() {
        // No .env is a device profile; a malformed one must still fail startup.
        assert!(dotenv_optional(Ok(std::path::PathBuf::from(".env"))).is_ok());
        assert!(
            dotenv_optional(Err(dotenvy::Error::Io(std::io::Error::from(
                std::io::ErrorKind::NotFound
            ))))
            .is_ok()
        );
        assert!(dotenv_optional(Err(dotenvy::Error::LineParse("KEY".into(), 1))).is_err());
    }

    // The outcome mapping is unit-tested next to `ProcessOutcome`; this guards
    // that the process entry maps the wipe outcomes to their documented codes.
    #[test]
    fn wipe_codes_distinct() {
        assert_ne!(
            ProcessOutcome::WipeComplete.exit_code(),
            ProcessOutcome::WipeIncomplete.exit_code()
        );
        assert!(ProcessOutcome::WipeIncomplete.exit_code().is_some());
    }
}
