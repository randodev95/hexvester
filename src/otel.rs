use opentelemetry::global;
use opentelemetry::trace::TracerProvider as _;
use opentelemetry_sdk::{propagation::TraceContextPropagator, trace as sdktrace};
use tracing_subscriber::prelude::*;
use std::path::PathBuf;
use std::fs::OpenOptions;

pub fn init_otel(log_file: Option<PathBuf>) {
    global::set_text_map_propagator(TraceContextPropagator::new());

    let tracer = opentelemetry_stdout::SpanExporter::default();
    let tracer_provider = sdktrace::TracerProvider::builder()
        .with_simple_exporter(tracer)
        .build();

    let tracer = tracer_provider.tracer("hexvester");
    global::set_tracer_provider(tracer_provider);

    let otel_layer = tracing_opentelemetry::layer().with_tracer(tracer);
    let filter = tracing_subscriber::EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info"));
    
    if let Some(path) = log_file {
        let file = OpenOptions::new()
            .create(true)
            .append(true)
            .open(&path)
            .expect("Failed to open log file");

        // Simple synchronized multi-writer
        let registry = tracing_subscriber::registry()
            .with(filter)
            .with(otel_layer)
            .with(tracing_subscriber::fmt::layer().with_ansi(true)) // Stdout
            .with(tracing_subscriber::fmt::layer()
                .with_writer(file)
                .with_ansi(false)); // File
                
        registry.init();
    } else {
        tracing_subscriber::registry()
            .with(filter)
            .with(otel_layer)
            .with(tracing_subscriber::fmt::layer())
            .init();
    }
}
