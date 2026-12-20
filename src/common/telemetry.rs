// Copyright 2026 Onehouse, Inc.
// SPDX-License-Identifier: Apache-2.0

//! Metrics, structured logs and OTLP traces. Never point `SPURDB_EXPORT_TRACES_OTLP_ENDPOINT`
//! at the same instance: it is a feedback loop.

use metrics::{counter, describe_counter, describe_gauge, describe_histogram, histogram, Unit};
use metrics_exporter_prometheus::{PrometheusBuilder, PrometheusHandle};
use std::time::Instant;

/// Metric names: a dashboard contract, so renames break queries silently.
pub mod names {
    /// By `outcome`: accepted or each rejection cause.
    pub const EXPORTS: &str = "spurdb_exports_total";
    pub const SPANS: &str = "spurdb_spans_total";
    pub const BYTES: &str = "spurdb_write_request_bytes_total";

    /// Per `worker`, differenced from cumulative busy time between scrapes.
    pub const WORKER_BUSY: &str = "spurdb_runtime_worker_busy_ratio";
    pub const GLOBAL_QUEUE: &str = "spurdb_runtime_global_queue_depth";
    pub const ALIVE_TASKS: &str = "spurdb_runtime_alive_tasks";
    pub const BLOCKING_THREADS: &str = "spurdb_runtime_blocking_threads";
    pub const BLOCKING_IDLE: &str = "spurdb_runtime_blocking_idle_threads";
    pub const BLOCKING_QUEUE: &str = "spurdb_runtime_blocking_queue_depth";

    /// After compression; [`BYTES`] is decoded input.
    pub const SINK_BYTES: &str = "spurdb_sink_bytes_total";

    pub const SNAPSHOTS: &str = "spurdb_iceberg_snapshots_total";
    pub const SNAPSHOT_FILES: &str = "spurdb_iceberg_snapshot_files";

    pub const EXPIRED_SNAPSHOTS: &str = "spurdb_iceberg_expired_snapshots_total";
    pub const MAINTENANCE_FILES_DELETED: &str = "spurdb_iceberg_files_deleted_total";
    pub const MAINTENANCE_SECONDS: &str = "spurdb_iceberg_maintenance_duration_seconds";
    pub const MAINTENANCE_FAILURES: &str = "spurdb_iceberg_maintenance_failures_total";
    pub const COMMIT_FAILURES_CONSECUTIVE: &str = "spurdb_iceberg_commit_failures_consecutive";
    pub const SECONDS_SINCE_LAST_COMMIT: &str = "spurdb_iceberg_seconds_since_last_commit";

    pub const READ_QUERIES: &str = "spurdb_read_queries_total";
    pub const READ_QUERY_SECONDS: &str = "spurdb_read_query_seconds";
    pub const READ_ROWS: &str = "spurdb_read_rows_total";
    pub const READ_ACTIVE: &str = "spurdb_read_active_queries";
    pub const UI_REQUESTS: &str = "spurdb_ui_requests_total";
    pub const UI_REQUEST_SECONDS: &str = "spurdb_ui_request_seconds";

    /// By `stage`: `arrow`, `encode`, `put`.
    pub const SINK_STAGE_SECONDS: &str = "spurdb_sink_stage_duration_seconds";

    pub const STAGE_CPU_SECONDS: &str = "spurdb_stage_cpu_seconds_total";
    pub const PROCESS_CPU_SECONDS: &str = "spurdb_process_cpu_seconds_total";

    pub const OBJECT_BYTES: &str = "spurdb_object_bytes";

    /// By `stage`: decode / convert / submit.
    pub const STAGE_SECONDS: &str = "spurdb_stage_duration_seconds";
    pub const REQUEST_SECONDS: &str = "spurdb_request_duration_seconds";

    pub const FLUSH_SECONDS: &str = "spurdb_flush_duration_seconds";
    pub const FLUSH_RECORDS: &str = "spurdb_flush_records";
    pub const FLUSHES: &str = "spurdb_flushes_total";
    pub const BUFFERED_RECORDS: &str = "spurdb_buffered_records";
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Outcome {
    Accepted,
    Malformed,
    UnsupportedMediaType,
    TooLarge,
    RateLimited,
    /// Shed on process-wide in-flight bytes.
    Overloaded,
    /// Refused while Iceberg commits keep failing.
    Unpublished,
    /// The body stream failed mid-read, e.g. a dropped connection.
    Aborted,
    SinkError,
}

impl Outcome {
    pub fn as_str(self) -> &'static str {
        match self {
            Outcome::Accepted => "accepted",
            Outcome::Malformed => "malformed",
            Outcome::UnsupportedMediaType => "unsupported_media_type",
            Outcome::TooLarge => "too_large",
            Outcome::RateLimited => "rate_limited",
            Outcome::Overloaded => "overloaded",
            Outcome::Unpublished => "unpublished",
            Outcome::Aborted => "aborted",
            Outcome::SinkError => "sink_error",
        }
    }
}

pub fn record_sink_stage(stage: &'static str, secs: f64) {
    metrics::histogram!(names::SINK_STAGE_SECONDS, "stage" => stage).record(secs);
}

/// Per-thread CPU seconds; does not advance while parked.
#[cfg(unix)]
pub fn thread_cpu_seconds() -> f64 {
    let mut ts = libc::timespec {
        tv_sec: 0,
        tv_nsec: 0,
    };
    // SAFETY: `ts` is a valid timespec and clock_gettime writes only through it.
    if unsafe { libc::clock_gettime(libc::CLOCK_THREAD_CPUTIME_ID, &mut ts) } == 0 {
        ts.tv_sec as f64 + ts.tv_nsec as f64 / 1e9
    } else {
        0.0
    }
}

#[cfg(not(unix))]
pub fn thread_cpu_seconds() -> f64 {
    0.0
}

pub fn time_sink_stage<T>(stage: &'static str, f: impl FnOnce() -> T) -> T {
    let t0 = std::time::Instant::now();
    let c0 = thread_cpu_seconds();
    let out = f();
    record_sink_stage(stage, t0.elapsed().as_secs_f64());
    record_stage_cpu(stage, thread_cpu_seconds() - c0);
    out
}

/// Wall time only: a CPU delta across an await counts whatever else the reactor ran.
pub fn record_stage_wall(stage: &'static str, seconds: f64) {
    histogram!(names::STAGE_SECONDS, "stage" => stage).record(seconds);
}

#[cfg(unix)]
pub fn record_process_cpu() {
    let mut ru: libc::rusage = unsafe { std::mem::zeroed() };
    if unsafe { libc::getrusage(libc::RUSAGE_SELF, &mut ru) } == 0 {
        let micros = |tv: libc::timeval| tv.tv_sec as u64 * 1_000_000 + tv.tv_usec as u64;
        counter!(names::PROCESS_CPU_SECONDS, "mode" => "user").absolute(micros(ru.ru_utime));
        counter!(names::PROCESS_CPU_SECONDS, "mode" => "system").absolute(micros(ru.ru_stime));
    }
}

#[cfg(not(unix))]
pub fn record_process_cpu() {}

pub fn record_buffered_records(n: usize) {
    metrics::gauge!(names::BUFFERED_RECORDS).set(n as f64);
}

pub fn record_stage_cpu(stage: &'static str, seconds: f64) {
    if seconds > 0.0 {
        counter!(names::STAGE_CPU_SECONDS, "stage" => stage).increment((seconds * 1e6) as u64);
    }
}

/// Stored in microseconds (integer counters); [`render`] exports seconds.
const MICROSECOND_COUNTERS: &[&str] = &[names::STAGE_CPU_SECONDS, names::PROCESS_CPU_SECONDS];

/// The Prometheus exposition, with microsecond counters converted to seconds.
pub fn render(handle: &PrometheusHandle) -> String {
    micros_to_seconds(&handle.render())
}

fn micros_to_seconds(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    for line in text.lines() {
        let is_micro = MICROSECOND_COUNTERS.iter().any(|n| {
            line.strip_prefix(n)
                .is_some_and(|rest| rest.starts_with('{') || rest.starts_with(' '))
        });
        let converted = is_micro
            .then(|| line.rsplit_once(' '))
            .flatten()
            .and_then(|(head, v)| {
                let v: f64 = v.parse().ok()?;
                Some(format!("{head} {}", v / 1e6))
            });
        out.push_str(converted.as_deref().unwrap_or(line));
        out.push('\n');
    }
    out
}

pub fn record_snapshot_committed(files: usize) {
    metrics::counter!(names::SNAPSHOTS).increment(1);
    metrics::histogram!(names::SNAPSHOT_FILES).record(files as f64);
}

pub fn record_expiry(seconds: f64, expired: usize, files: usize) {
    metrics::counter!(names::EXPIRED_SNAPSHOTS).increment(expired as u64);
    metrics::counter!(names::MAINTENANCE_FILES_DELETED, "op" => "expire").increment(files as u64);
    metrics::histogram!(names::MAINTENANCE_SECONDS, "op" => "expire").record(seconds);
}

pub fn record_commit_health(consecutive_failures: u32, since_last_commit: f64) {
    metrics::gauge!(names::COMMIT_FAILURES_CONSECUTIVE).set(consecutive_failures as f64);
    metrics::gauge!(names::SECONDS_SINCE_LAST_COMMIT).set(since_last_commit);
}

pub fn record_maintenance_failure(op: &'static str) {
    metrics::counter!(names::MAINTENANCE_FAILURES, "op" => op).increment(1);
}

pub fn record_object_written(bytes: usize) {
    metrics::counter!(names::SINK_BYTES).increment(bytes as u64);
    metrics::histogram!(names::OBJECT_BYTES).record(bytes as f64);
}

/// A guard, not a closure, so `?` works inside the timed region.
pub struct StageTimer {
    stage: &'static str,
    started: Instant,
    cpu_started: f64,
}

impl StageTimer {
    pub fn start(stage: &'static str) -> Self {
        Self {
            stage,
            started: Instant::now(),
            cpu_started: thread_cpu_seconds(),
        }
    }

    pub fn finish(self) {
        histogram!(names::STAGE_SECONDS, "stage" => self.stage)
            .record(self.started.elapsed().as_secs_f64());
        record_stage_cpu(self.stage, thread_cpu_seconds() - self.cpu_started);
    }
}

pub fn record_request(seconds: f64, outcome: Outcome) {
    histogram!(names::REQUEST_SECONDS).record(seconds);
    counter!(names::EXPORTS, "outcome" => outcome.as_str()).increment(1);
}

pub fn record_accepted(spans: usize, bytes: usize) {
    counter!(names::SPANS).increment(spans as u64);
    counter!(names::BYTES).increment(bytes as u64);
}

pub fn record_flush(seconds: f64, records: usize, reason: &'static str) {
    histogram!(names::FLUSH_SECONDS).record(seconds);
    histogram!(names::FLUSH_RECORDS).record(records as f64);
    counter!(names::FLUSHES, "reason" => reason).increment(1);
}

pub fn init_metrics() -> Result<PrometheusHandle, Box<dyn std::error::Error + Send + Sync>> {
    const SECONDS: &[f64] = &[
        0.0001, 0.0005, 0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0,
    ];
    // Past the default query timeout, so a timeout is not lost in +Inf.
    const READ_SECONDS: &[f64] = &[
        0.001, 0.01, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0, 30.0, 60.0, 120.0,
    ];
    const RECORDS: &[f64] = &[1.0, 10.0, 100.0, 512.0, 1000.0, 5000.0, 10000.0, 50000.0];

    let handle = PrometheusBuilder::new()
        .set_buckets_for_metric(
            metrics_exporter_prometheus::Matcher::Suffix("_seconds".into()),
            SECONDS,
        )?
        .set_buckets_for_metric(
            metrics_exporter_prometheus::Matcher::Full(names::READ_QUERY_SECONDS.into()),
            READ_SECONDS,
        )?
        .set_buckets_for_metric(
            metrics_exporter_prometheus::Matcher::Full(names::UI_REQUEST_SECONDS.into()),
            READ_SECONDS,
        )?
        .set_buckets_for_metric(
            metrics_exporter_prometheus::Matcher::Full(names::FLUSH_RECORDS.into()),
            RECORDS,
        )?
        .install_recorder()?;

    describe_counter!(names::EXPORTS, "OTLP exports received, by outcome");
    describe_counter!(names::SPANS, "Spans accepted");
    describe_counter!(names::BYTES, Unit::Bytes, "Request body bytes accepted");
    describe_histogram!(
        names::STAGE_SECONDS,
        Unit::Seconds,
        "Per-stage duration within a request"
    );
    describe_histogram!(
        names::REQUEST_SECONDS,
        Unit::Seconds,
        "End-to-end request duration, including the ack wait"
    );
    describe_histogram!(names::FLUSH_SECONDS, Unit::Seconds, "Sink flush duration");
    describe_histogram!(names::FLUSH_RECORDS, "Records per flush");
    describe_counter!(names::FLUSHES, "Flushes, by reason");
    describe_counter!(names::SNAPSHOTS, "Iceberg snapshots committed");
    describe_histogram!(names::SNAPSHOT_FILES, "Data files per committed snapshot");
    describe_counter!(names::EXPIRED_SNAPSHOTS, "Iceberg snapshots expired");
    describe_counter!(
        names::MAINTENANCE_FILES_DELETED,
        "Files actually deleted from object storage by maintenance"
    );
    describe_histogram!(
        names::MAINTENANCE_SECONDS,
        Unit::Seconds,
        "Duration of a maintenance pass, by op"
    );
    describe_counter!(
        names::MAINTENANCE_FAILURES,
        "Maintenance passes that failed, by op"
    );
    describe_gauge!(
        names::COMMIT_FAILURES_CONSECUTIVE,
        "Snapshot commits that failed since the last successful one"
    );
    describe_gauge!(
        names::SECONDS_SINCE_LAST_COMMIT,
        Unit::Seconds,
        "Seconds since the last successful snapshot commit, or since the writer started"
    );
    describe_counter!(names::READ_QUERIES, "Read calls, by kind and outcome");
    describe_histogram!(
        names::READ_QUERY_SECONDS,
        Unit::Seconds,
        "Read call duration, by kind and outcome"
    );
    describe_counter!(names::READ_ROWS, "Rows streamed to read clients");
    describe_counter!(
        names::UI_REQUESTS,
        "UI API requests, by endpoint and outcome"
    );
    describe_histogram!(
        names::UI_REQUEST_SECONDS,
        Unit::Seconds,
        "UI API request duration, by endpoint"
    );
    describe_counter!(
        names::STAGE_CPU_SECONDS,
        Unit::Seconds,
        "Thread CPU seconds, by stage"
    );
    describe_counter!(
        names::PROCESS_CPU_SECONDS,
        Unit::Seconds,
        "Process CPU seconds since start, by mode"
    );
    describe_gauge!(
        names::BUFFERED_RECORDS,
        "Records buffered in the writer, not yet flushed"
    );
    describe_gauge!(
        names::READ_ACTIVE,
        "Read calls holding a concurrency permit; DuckDB threads can outlive a timeout briefly"
    );

    Ok(handle)
}

pub fn init_tracing() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    use tracing_subscriber::layer::SubscriberExt;
    use tracing_subscriber::util::SubscriberInitExt;
    use tracing_subscriber::EnvFilter;

    let filter = EnvFilter::try_from_env("SPURDB_LOG_LEVEL")
        .unwrap_or_else(|_| EnvFilter::new("info,spurdb=debug"));
    let json = std::env::var("SPURDB_LOG_FORMAT").as_deref() == Ok("json");

    // Boxed so the json and plain branches have the same type.
    let fmt_layer: Box<dyn tracing_subscriber::Layer<_> + Send + Sync> = if json {
        Box::new(
            tracing_subscriber::fmt::layer()
                .json()
                .flatten_event(true)
                .with_writer(redacting_stdout),
        )
    } else {
        Box::new(tracing_subscriber::fmt::layer().with_writer(redacting_stdout))
    };

    let otlp = match std::env::var("SPURDB_EXPORT_TRACES_OTLP_ENDPOINT") {
        Ok(endpoint) if !endpoint.is_empty() => Some(otlp_layer(&endpoint)?),
        _ => None,
    };

    tracing_subscriber::registry()
        .with(filter)
        .with(fmt_layer)
        .with(otlp)
        .try_init()?;
    Ok(())
}

/// Credential keys, ASCII case-insensitive; reqsign's STS errors embed the request URL.
const SECRET_KEYS: [&[u8]; 9] = [
    b"WebIdentityToken",
    b"X-Amz-Security-Token",
    b"X-Amz-Signature",
    b"Signature",
    b"SessionToken",
    b"SecretAccessKey",
    b"access_token",
    b"Authorization",
    b"sig",
];

const REDACTED: &[u8] = b"<redacted>";

/// So `sig` does not match inside `design=`.
fn is_boundary(b: u8) -> bool {
    matches!(
        b,
        b'?' | b'&' | b'"' | b'\'' | b' ' | b',' | b'{' | b'(' | b':' | b'/' | b'<' | b'\t' | b'\n'
    )
}

fn is_value(b: u8) -> bool {
    b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'~' | b'%' | b'+' | b'/' | b'=' | b'-')
}

fn value_after(s: &[u8], i: usize, key: &[u8]) -> Option<(usize, usize)> {
    if !s.get(i..i + key.len())?.eq_ignore_ascii_case(key) {
        return None;
    }
    let skip = |mut j: usize, set: &[u8]| {
        while s.get(j).is_some_and(|b| set.contains(b)) {
            j += 1;
        }
        j
    };
    let j = skip(i + key.len(), b"\"'\\");
    if !matches!(s.get(j), Some(b'=' | b':' | b'>')) {
        return None;
    }
    let start = skip(j + 1, b" \t\"'\\");
    let run = |j: usize| j + s[j..].iter().take_while(|&&b| is_value(b)).count();
    let mut end = run(start);
    if key == b"Authorization"
        && s.get(end) == Some(&b' ')
        && s.get(end + 1).is_some_and(|&b| is_value(b))
    {
        end = run(end + 1);
    }
    (end > start).then_some((start, end))
}

fn next_secret(s: &[u8], from: usize) -> Option<(usize, usize)> {
    (from..s.len())
        .filter(|&i| i == 0 || is_boundary(s[i - 1]))
        .find_map(|i| SECRET_KEYS.iter().find_map(|k| value_after(s, i, k)))
}

fn redact_bytes(s: &[u8]) -> Option<Vec<u8>> {
    let mut span = next_secret(s, 0);
    span?;
    let mut out = Vec::with_capacity(s.len());
    let mut copied = 0;
    while let Some((start, end)) = span {
        out.extend_from_slice(&s[copied..start]);
        out.extend_from_slice(REDACTED);
        copied = end;
        span = next_secret(s, end);
    }
    out.extend_from_slice(&s[copied..]);
    Some(out)
}

/// Masks credential values. OTLP-exported spans are not redacted.
pub fn redact(line: &str) -> std::borrow::Cow<'_, str> {
    match redact_bytes(line.as_bytes()) {
        None => std::borrow::Cow::Borrowed(line),
        // Cuts fall after ASCII bytes only, so this is valid UTF-8.
        Some(v) => std::borrow::Cow::Owned(
            String::from_utf8(v)
                .unwrap_or_else(|e| String::from_utf8_lossy(e.as_bytes()).into_owned()),
        ),
    }
}

fn redacting_stdout() -> Redacting<std::io::Stdout> {
    Redacting::new(std::io::stdout())
}

/// Writes one event redacted on drop: fmt makes one writer per event.
struct Redacting<W: std::io::Write> {
    inner: W,
    buf: Vec<u8>,
}

impl<W: std::io::Write> Redacting<W> {
    fn new(inner: W) -> Self {
        Self {
            inner,
            buf: Vec::new(),
        }
    }
}

impl<W: std::io::Write> std::io::Write for Redacting<W> {
    fn write(&mut self, b: &[u8]) -> std::io::Result<usize> {
        self.buf.extend_from_slice(b);
        Ok(b.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        // Taken first so a failed write is not re-emitted by the Drop flush.
        let buf = std::mem::take(&mut self.buf);
        if !buf.is_empty() {
            self.inner
                .write_all(redact_bytes(&buf).as_deref().unwrap_or(&buf))?;
        }
        self.inner.flush()
    }
}

impl<W: std::io::Write> Drop for Redacting<W> {
    fn drop(&mut self) {
        let _ = std::io::Write::flush(self);
    }
}

fn otlp_layer<S>(
    endpoint: &str,
) -> Result<
    Box<dyn tracing_subscriber::Layer<S> + Send + Sync>,
    Box<dyn std::error::Error + Send + Sync>,
>
where
    S: tracing::Subscriber + for<'a> tracing_subscriber::registry::LookupSpan<'a> + Send + Sync,
{
    use opentelemetry::trace::TracerProvider as _;
    use opentelemetry_otlp::WithExportConfig;

    let exporter = opentelemetry_otlp::SpanExporter::builder()
        .with_http()
        .with_endpoint(endpoint)
        .build()?;

    // Sampled so export cost does not distort what is measured.
    let ratio = match std::env::var("SPURDB_EXPORT_TRACES_SAMPLE_RATIO") {
        Err(_) => 0.01,
        Ok(v) => match v.trim().parse::<f64>() {
            Ok(r) if (0.0..=1.0).contains(&r) => r,
            _ => {
                return Err(format!(
                    "SPURDB_EXPORT_TRACES_SAMPLE_RATIO must be in [0, 1], got {v:?}"
                )
                .into())
            }
        },
    };

    let provider = opentelemetry_sdk::trace::SdkTracerProvider::builder()
        .with_sampler(opentelemetry_sdk::trace::Sampler::TraceIdRatioBased(ratio))
        .with_batch_exporter(exporter)
        .with_resource(
            opentelemetry_sdk::Resource::builder()
                .with_service_name("spurdb")
                .build(),
        )
        .build();

    let tracer = provider.tracer("spurdb");
    opentelemetry::global::set_tracer_provider(provider);
    Ok(Box::new(tracing_opentelemetry::layer().with_tracer(tracer)))
}

/// Blocking-pool metrics need `tokio_unstable`.
pub fn spawn_runtime_metrics(interval: std::time::Duration) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let h = tokio::runtime::Handle::current();
        let workers = h.metrics().num_workers();
        let mut last: Vec<std::time::Duration> = (0..workers)
            .map(|i| h.metrics().worker_total_busy_duration(i))
            .collect();
        let mut tick = tokio::time::interval(interval);
        tick.tick().await;
        loop {
            tick.tick().await;
            let m = h.metrics();
            for (i, prev) in last.iter_mut().enumerate() {
                let now = m.worker_total_busy_duration(i);
                let busy = now.saturating_sub(*prev);
                *prev = now;
                metrics::gauge!(names::WORKER_BUSY, "worker" => i.to_string())
                    .set(busy.as_secs_f64() / interval.as_secs_f64());
            }
            metrics::gauge!(names::GLOBAL_QUEUE).set(m.global_queue_depth() as f64);
            metrics::gauge!(names::ALIVE_TASKS).set(m.num_alive_tasks() as f64);
            #[cfg(tokio_unstable)]
            {
                metrics::gauge!(names::BLOCKING_THREADS).set(m.num_blocking_threads() as f64);
                metrics::gauge!(names::BLOCKING_IDLE).set(m.num_idle_blocking_threads() as f64);
                metrics::gauge!(names::BLOCKING_QUEUE).set(m.blocking_queue_depth() as f64);
            }
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    // Losing tokio_unstable compiles cleanly to fewer series.
    #[test]
    fn blocking_pool_metrics_are_reachable() {
        // Assert in the body: `#[cfg]` on the test would silently delete it.
        #[cfg(not(tokio_unstable))]
        panic!(
            "tokio_unstable is not set -- .cargo/config.toml lost its rustflags, \
                and the blocking-pool gauges are silently compiled out"
        );

        #[cfg(tokio_unstable)]
        {
            let rt = tokio::runtime::Builder::new_multi_thread()
                .worker_threads(1)
                .max_blocking_threads(3)
                .enable_all()
                .build()
                .unwrap();
            let m = rt.metrics();
            assert!(m.num_idle_blocking_threads() <= m.num_blocking_threads());
            let _ = m.blocking_queue_depth();
        }
    }

    #[test]
    fn blocking_metric_names_are_stable() {
        assert_eq!(names::BLOCKING_THREADS, "spurdb_runtime_blocking_threads");
        assert_eq!(names::BLOCKING_IDLE, "spurdb_runtime_blocking_idle_threads");
        assert_eq!(names::BLOCKING_QUEUE, "spurdb_runtime_blocking_queue_depth");
    }

    #[test]
    fn outcome_labels_are_stable_and_distinct() {
        let all = [
            Outcome::Accepted,
            Outcome::Malformed,
            Outcome::UnsupportedMediaType,
            Outcome::TooLarge,
            Outcome::RateLimited,
            Outcome::Overloaded,
            Outcome::Unpublished,
            Outcome::Aborted,
            Outcome::SinkError,
        ];
        let labels: Vec<&str> = all.iter().map(|o| o.as_str()).collect();
        assert_eq!(
            labels,
            [
                "accepted",
                "malformed",
                "unsupported_media_type",
                "too_large",
                "rate_limited",
                "overloaded",
                "unpublished",
                "aborted",
                "sink_error"
            ]
        );
        let mut sorted = labels.clone();
        sorted.sort_unstable();
        sorted.dedup();
        assert_eq!(sorted.len(), labels.len(), "labels must be distinct");
    }

    #[test]
    fn metric_names_follow_prometheus_conventions() {
        for n in [
            names::EXPORTS,
            names::SPANS,
            names::BYTES,
            names::STAGE_SECONDS,
            names::REQUEST_SECONDS,
            names::FLUSH_SECONDS,
            names::FLUSH_RECORDS,
            names::FLUSHES,
            names::BUFFERED_RECORDS,
            names::READ_QUERIES,
            names::READ_QUERY_SECONDS,
            names::READ_ROWS,
            names::READ_ACTIVE,
            names::UI_REQUESTS,
            names::UI_REQUEST_SECONDS,
        ] {
            assert!(n.starts_with("spurdb_"), "{n} lacks the namespace");
            assert!(
                n.chars().all(|c| c.is_ascii_lowercase() || c == '_'),
                "{n} is not snake_case"
            );
        }
        for n in [
            names::EXPORTS,
            names::SPANS,
            names::BYTES,
            names::FLUSHES,
            names::READ_QUERIES,
            names::READ_ROWS,
            names::UI_REQUESTS,
            names::STAGE_CPU_SECONDS,
        ] {
            assert!(n.ends_with("_total"), "counter {n} should end in _total");
        }
        for n in [
            names::STAGE_SECONDS,
            names::REQUEST_SECONDS,
            names::FLUSH_SECONDS,
            names::READ_QUERY_SECONDS,
            names::UI_REQUEST_SECONDS,
        ] {
            assert!(
                n.ends_with("_seconds"),
                "duration {n} should end in _seconds"
            );
        }
    }
}

#[cfg(test)]
mod stage_cpu_tests {
    use super::*;

    #[test]
    fn cpu_counters_render_in_seconds() {
        let raw = "# TYPE spurdb_stage_cpu_seconds_total counter\n\
                   spurdb_stage_cpu_seconds_total{stage=\"decode\"} 1500000\n\
                   spurdb_process_cpu_seconds_total{mode=\"user\"} 250\n\
                   spurdb_spans_total 1500000\n";
        let out = micros_to_seconds(raw);
        assert_eq!(
            out,
            "# TYPE spurdb_stage_cpu_seconds_total counter\n\
             spurdb_stage_cpu_seconds_total{stage=\"decode\"} 1.5\n\
             spurdb_process_cpu_seconds_total{mode=\"user\"} 0.00025\n\
             spurdb_spans_total 1500000\n"
        );
    }

    #[test]
    fn sleeping_accrues_wall_but_not_cpu() {
        let c0 = thread_cpu_seconds();
        let w0 = Instant::now();
        std::thread::sleep(std::time::Duration::from_millis(120));
        let cpu = thread_cpu_seconds() - c0;
        let wall = w0.elapsed().as_secs_f64();

        assert!(wall >= 0.10, "wall {wall} should cover the sleep");
        assert!(cpu < 0.02, "sleeping burned {cpu}s of cpu; should be ~0");
    }

    /// Spins on CPU time, not wall time, which flakes under a parallel suite.
    #[test]
    fn spinning_accrues_cpu() {
        let c0 = thread_cpu_seconds();
        let w0 = Instant::now();
        let mut x = 0u64;
        while thread_cpu_seconds() - c0 < 0.05 && w0.elapsed().as_secs_f64() < 2.0 {
            for _ in 0..10_000 {
                x = x.wrapping_add(1);
            }
            std::hint::black_box(x);
        }
        let cpu = thread_cpu_seconds() - c0;
        assert!(
            cpu >= 0.05,
            "spinning for 2 s of wall burned only {cpu}s of cpu"
        );
    }
}

#[cfg(test)]
mod redact_tests {
    use super::*;
    use std::io::Write;
    use std::sync::{Arc, Mutex};

    #[test]
    fn sts_token_is_masked_in_a_json_line() {
        let line = r#"{"message":"Error loading credential","error":"context: { url: https://sts.us-west-2.amazonaws.com/?Action=AssumeRoleWithWebIdentity&RoleArn=arn%3Aaws&WebIdentityToken=eyJhbGci.eyJhdWQi.sig-part_1&Version=2011-06-15 }"}"#;
        let out = redact(line);
        assert!(!out.contains("eyJ"), "{out}");
        assert!(
            out.contains("WebIdentityToken=<redacted>&Version=2011-06-15"),
            "{out}"
        );
        assert!(out.contains("RoleArn=arn%3Aaws"));
    }

    #[test]
    fn every_occurrence_and_end_of_line() {
        let out = redact("a X-Amz-Signature=abc b X-Amz-Signature=def\nX-Amz-Security-Token=zzz");
        assert_eq!(out, "a X-Amz-Signature=<redacted> b X-Amz-Signature=<redacted>\nX-Amz-Security-Token=<redacted>");
    }

    #[test]
    fn separators_and_case() {
        for (input, want) in [
            (
                "?x-amz-signature=abc&a=1",
                "?x-amz-signature=<redacted>&a=1",
            ),
            (
                r#"{"SessionToken":"abc","n":1}"#,
                r#"{"SessionToken":"<redacted>","n":1}"#,
            ),
            ("secretaccesskey: abc, n", "secretaccesskey: <redacted>, n"),
            (
                "<SessionToken>abc</SessionToken>",
                "<SessionToken><redacted></SessionToken>",
            ),
            ("u?sig=abc&b", "u?sig=<redacted>&b"),
            (
                "Authorization: Bearer abc.def x",
                "Authorization: <redacted> x",
            ),
            ("access_token=abc", "access_token=<redacted>"),
        ] {
            assert_eq!(redact(input), want, "{input}");
        }
    }

    #[test]
    fn keys_only_match_at_a_token_boundary() {
        for clean in [
            "design=abc",
            "?mysig=abc",
            "x.SessionToken=abc",
            "signal=1",
            "sig",
        ] {
            assert!(
                matches!(redact(clean), std::borrow::Cow::Borrowed(_)),
                "{clean}"
            );
        }
    }

    #[test]
    fn tail_after_the_value_is_preserved() {
        let escaped = r#"{"error":"body: {\"SessionToken\":\"abc/def+g==\",\"x\":1}"}"#;
        assert_eq!(
            redact(escaped),
            r#"{"error":"body: {\"SessionToken\":\"<redacted>\",\"x\":1}"}"#
        );
        let xml = "<Credentials><SessionToken>abc%2Fdef</SessionToken><Expiration>";
        assert_eq!(
            redact(xml),
            "<Credentials><SessionToken><redacted></SessionToken><Expiration>"
        );
    }

    #[test]
    fn clean_lines_are_not_copied() {
        assert!(matches!(
            redact("nothing secret here"),
            std::borrow::Cow::Borrowed(_)
        ));
    }

    #[test]
    fn writer_redacts_what_it_writes() {
        let mut sink = Vec::new();
        {
            let mut w = Redacting::new(&mut sink);
            w.write_all(b"url ?WebIdentityToken=").unwrap();
            w.write_all(b"secret&x=1\n").unwrap();
        }
        assert_eq!(
            String::from_utf8(sink).unwrap(),
            "url ?WebIdentityToken=<redacted>&x=1\n"
        );
    }

    struct FailOnce<'a> {
        failed: bool,
        sink: &'a mut Vec<u8>,
    }

    impl Write for FailOnce<'_> {
        fn write(&mut self, b: &[u8]) -> std::io::Result<usize> {
            if !self.failed {
                self.failed = true;
                return Err(std::io::Error::other("boom"));
            }
            self.sink.extend_from_slice(b);
            Ok(b.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    #[test]
    fn a_failed_write_is_not_re_emitted_on_drop() {
        let mut sink = Vec::new();
        {
            let mut w = Redacting::new(FailOnce {
                failed: false,
                sink: &mut sink,
            });
            w.write_all(b"line\n").unwrap();
            assert!(w.flush().is_err());
        }
        assert!(sink.is_empty(), "{:?}", String::from_utf8_lossy(&sink));
    }

    #[derive(Clone, Default)]
    struct Shared(Arc<Mutex<Vec<u8>>>);

    impl Write for Shared {
        fn write(&mut self, b: &[u8]) -> std::io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(b);
            Ok(b.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    fn emit_through(json: bool) -> String {
        use tracing_subscriber::layer::SubscriberExt;
        let out = Shared::default();
        let w = out.clone();
        let make = move || Redacting::new(w.clone());
        let layer: Box<dyn tracing_subscriber::Layer<_> + Send + Sync> = if json {
            Box::new(
                tracing_subscriber::fmt::layer()
                    .json()
                    .flatten_event(true)
                    .with_writer(make),
            )
        } else {
            Box::new(tracing_subscriber::fmt::layer().with_writer(make))
        };
        let subscriber = tracing_subscriber::registry().with(layer);
        tracing::subscriber::with_default(subscriber, || {
            tracing::error!(
                error = "url: https://sts/?WebIdentityToken=eyJsecret.tok&Version=1",
                "Error loading credential ?X-Amz-Signature=deadbeef&a=1"
            );
        });
        let bytes = out.0.lock().unwrap().clone();
        String::from_utf8(bytes).unwrap()
    }

    #[test]
    fn fmt_layer_output_is_redacted() {
        for json in [true, false] {
            let out = emit_through(json);
            assert!(!out.contains("eyJsecret"), "{out}");
            assert!(!out.contains("deadbeef"), "{out}");
            assert!(
                out.contains("WebIdentityToken=<redacted>&Version=1"),
                "{out}"
            );
            assert!(out.contains("X-Amz-Signature=<redacted>&a=1"), "{out}");
        }
    }
}
