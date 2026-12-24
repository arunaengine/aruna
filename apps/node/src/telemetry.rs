//! Sets up tracing: the log filter, text or JSON output, the OpenTelemetry tracer and panic logs.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::io::IsTerminal;
use std::panic::PanicHookInfo;
use std::sync::OnceLock;

use aruna_config::settings::{ProcessEnv, SettingsEnv};
use opentelemetry::KeyValue;
use opentelemetry::global;
use opentelemetry::trace::TracerProvider;
use opentelemetry_sdk::Resource;
use opentelemetry_sdk::propagation::TraceContextPropagator;
use opentelemetry_sdk::trace::SdkTracerProvider;
use tracing_subscriber::EnvFilter;
use tracing_subscriber::Layer;
use tracing_subscriber::layer::SubscriberExt;
use tracing_subscriber::util::SubscriberInitExt;

const DEFAULT_LOG_FILTER: &str = concat!(
    "error,",
    "aruna=debug,",
    "aruna_api=debug,",
    "aruna_blob=debug,",
    "aruna_compute=info,",
    "aruna_core=debug,",
    "aruna_p2p=info,",
    "aruna_ops_work=info,",
    "aruna_ops_data=info,",
    "aruna_ops_identity=info,",
    "aruna_search=debug,",
    "aruna_storage=debug,",
    "aruna_scheduler=debug"
);

static TRACER_PROVIDER: OnceLock<SdkTracerProvider> = OnceLock::new();

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum LogFormat {
    Text,
    Json,
}

fn parse_log_format(value: Option<&str>) -> LogFormat {
    match value.map(|raw| raw.trim().to_ascii_lowercase()).as_deref() {
        Some("json") => LogFormat::Json,
        _ => LogFormat::Text,
    }
}

pub fn init_tracing() {
    global::set_text_map_propagator(TraceContextPropagator::new());

    let filter = log_filter(&ProcessEnv);
    let fmt_layer = match parse_log_format(std::env::var("LOG_FORMAT").ok().as_deref()) {
        LogFormat::Json => tracing_subscriber::fmt::layer()
            .json()
            .with_target(true)
            .with_file(true)
            .with_line_number(true)
            .boxed(),
        // Colour only a terminal: escape codes in a log file or container stream
        // break field matching for log ingestion.
        LogFormat::Text => tracing_subscriber::fmt::layer()
            .with_ansi(std::io::stdout().is_terminal())
            .with_target(true)
            .with_file(true)
            .with_line_number(true)
            .boxed(),
    };

    let provider = build_tracer_provider();
    let tracer = provider.tracer("aruna");
    let _ = TRACER_PROVIDER.set(provider.clone());
    global::set_tracer_provider(provider);

    let _ = tracing_subscriber::registry()
        .with(filter)
        .with(fmt_layer)
        .with(tracing_opentelemetry::layer().with_tracer(tracer))
        .try_init();
}

fn log_filter(env: &dyn SettingsEnv) -> EnvFilter {
    set_value(env, EnvFilter::DEFAULT_ENV)
        .and_then(|value| EnvFilter::try_new(value).ok())
        .unwrap_or_else(|| EnvFilter::new(DEFAULT_LOG_FILTER))
}

pub fn shutdown_tracing() {
    if let Some(provider) = TRACER_PROVIDER.get() {
        let _ = provider.shutdown();
    }
}

/// Also writes each panic to the node log, after the output of the hook installed before. A
/// release build aborts right after its hooks ran, so this is the last line a log shipper gets.
pub fn log_panics() {
    let previous = std::panic::take_hook();
    std::panic::set_hook(Box::new(move |panic| {
        previous(panic);
        report_panic(panic);
    }));
}

fn report_panic(panic: &PanicHookInfo<'_>) {
    let thread = std::thread::current();
    let location = panic.location().map(ToString::to_string);
    tracing::error!(
        event = "process.panic",
        thread = thread.name().unwrap_or("unnamed"),
        location = location.as_deref().unwrap_or("unknown"),
        reason = panic.payload_as_str().unwrap_or("no message"),
        "A thread panicked"
    );
}

fn build_tracer_provider() -> SdkTracerProvider {
    let builder = SdkTracerProvider::builder().with_resource(
        Resource::builder_empty()
            .with_service_name("aruna")
            .with_attributes([KeyValue::new("service.version", env!("CARGO_PKG_VERSION"))])
            .build(),
    );

    if exports_traces(&ProcessEnv) {
        return match opentelemetry_otlp::SpanExporter::builder()
            .with_tonic()
            .build()
        {
            Ok(exporter) => builder.with_batch_exporter(exporter).build(),
            Err(error) => {
                eprintln!("Failed to initialize OTLP span exporter: {error:?}");
                builder.build()
            }
        };
    }

    builder.build()
}

fn exports_traces(env: &dyn SettingsEnv) -> bool {
    [
        "OTEL_EXPORTER_OTLP_ENDPOINT",
        "OTEL_EXPORTER_OTLP_TRACES_ENDPOINT",
    ]
    .into_iter()
    .any(|key| set_value(env, key).is_some())
}

/// The settings template lists variables without a value, which count as not set.
fn set_value(env: &dyn SettingsEnv, key: &str) -> Option<String> {
    env.var(key).filter(|value| !value.trim().is_empty())
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::io::Write;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::{Arc, Mutex};

    use tracing_subscriber::layer::SubscriberExt;

    use super::{LogFormat, exports_traces, log_filter, log_panics, parse_log_format};

    #[derive(Clone, Default)]
    struct Captured(Arc<Mutex<Vec<u8>>>);

    impl Write for Captured {
        fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
            self.0.lock().unwrap().write(bytes)
        }

        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    // A panic reaches the node log as one JSON line, and the hook set before it still runs.
    #[test]
    fn panic_reaches_log() {
        let previous_ran = Arc::new(AtomicBool::new(false));
        let ran = previous_ran.clone();
        std::panic::set_hook(Box::new(move |_| ran.store(true, Ordering::SeqCst)));
        log_panics();

        let log = Captured::default();
        let sink = log.clone();
        let layer = tracing_subscriber::fmt::layer().json();
        let subscriber =
            tracing_subscriber::registry().with(layer.with_writer(move || sink.clone()));
        let panicked = std::thread::Builder::new()
            .name("parser".to_string())
            .spawn(move || {
                tracing::subscriber::with_default(subscriber, || {
                    panic!("bad row {}", 7);
                })
            })
            .unwrap()
            .join();
        let _ = std::panic::take_hook();

        assert!(panicked.is_err());
        assert!(previous_ran.load(Ordering::SeqCst));
        let written = log.0.lock().unwrap().clone();
        let line: serde_json::Value = serde_json::from_slice(&written).unwrap();
        assert_eq!(line["level"], "ERROR");
        assert_eq!(line["fields"]["reason"], "bad row 7");
        assert_eq!(line["fields"]["thread"], "parser");
        let location = line["fields"]["location"].as_str().unwrap();
        assert!(location.contains("telemetry.rs:"), "{location}");
    }

    #[test]
    fn log_defaults_text() {
        assert_eq!(parse_log_format(None), LogFormat::Text);
        assert_eq!(parse_log_format(Some("text")), LogFormat::Text);
        assert_eq!(parse_log_format(Some("garbage")), LogFormat::Text);
    }

    #[test]
    fn log_parses_json() {
        assert_eq!(parse_log_format(Some("json")), LogFormat::Json);
        assert_eq!(parse_log_format(Some("  JSON  ")), LogFormat::Json);
    }

    fn setting(key: &str, value: &str) -> BTreeMap<String, String> {
        BTreeMap::from([(key.to_string(), value.to_string())])
    }

    #[test]
    fn empty_filter_unset() {
        // The settings template leaves RUST_LOG empty, which must not silence the node.
        let unset = log_filter(&BTreeMap::<String, String>::new()).to_string();
        for blank in ["", "  "] {
            assert_eq!(
                log_filter(&setting("RUST_LOG", blank)).to_string(),
                unset,
                "{blank:?}"
            );
        }
        let chosen = log_filter(&setting("RUST_LOG", "warn"));
        assert_eq!(chosen.to_string(), "warn");
    }

    #[test]
    fn empty_endpoint_unset() {
        // The settings template leaves the endpoint empty, which must not start an export.
        for key in [
            "OTEL_EXPORTER_OTLP_ENDPOINT",
            "OTEL_EXPORTER_OTLP_TRACES_ENDPOINT",
        ] {
            assert!(!exports_traces(&setting(key, "")), "{key}");
            assert!(exports_traces(&setting(key, "http://collector:4317")));
        }
    }
}
