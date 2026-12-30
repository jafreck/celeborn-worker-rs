//! Metrics system orchestration and Prometheus, JSON, CSV, and Logger sinks.
//!
//! Mirrors Apache Celeborn 0.7.0:
//! - `org.apache.celeborn.common.metrics.sink.Sink` ([`Sink`])
//! - `org.apache.celeborn.common.metrics.sink.AbstractServlet` ([`AbstractServlet`], [`ServletHandler`])
//! - `org.apache.celeborn.common.metrics.sink.PrometheusServlet` ([`PrometheusServlet`])
//! - `org.apache.celeborn.common.metrics.sink.JsonServlet` ([`JsonServlet`], [`JsonConverter`], [`MetricData`])
//! - `org.apache.celeborn.common.metrics.sink.CsvSink` ([`CsvSink`])
//! - `org.apache.celeborn.common.metrics.sink.LoggerSink` ([`LoggerSink`])
//! - `org.apache.celeborn.common.metrics.MetricsSystem` ([`MetricsSystem`])

use std::collections::HashMap;
use std::fmt;
use std::fs::{self, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Condvar, Mutex as StdMutex};
use std::thread::JoinHandle as ThreadJoinHandle;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use crate::common::conf::CelebornConf;
use crate::common::config_entry::TimeUnit;
use crate::common::{CelebornError, Result};
use parking_lot::{Mutex, RwLock};
use regex::Regex;
use serde::{Deserialize, Serialize};
use std::sync::LazyLock;
use tokio::sync::Notify;
use tokio::task::JoinHandle as TokioJoinHandle;
use tracing::{error, info, warn};

use crate::metrics::core::{
    report_nanos_as_millis, AbstractSource, GaugeValue, Metric, MetricRegistry, MetricsConfig,
    MetricsUtils, NamedCounter, NamedGauge, NamedHistogram, NamedTimer, Properties, Source,
};

/// Shared dynamic list of registered metric sources.
pub type SharedSources = Arc<RwLock<Vec<Arc<dyn Source>>>>;

/// Factory closure used to instantiate custom static [`Source`] classes configured in
/// `metrics.properties`.
pub type SourceFactory = Arc<dyn Fn(&Properties) -> Result<Arc<dyn Source>> + Send + Sync>;

/// Factory closure used to instantiate custom [`Sink`] classes configured in
/// `metrics.properties`.
pub type SinkFactory =
    Arc<dyn Fn(Properties, Arc<MetricRegistry>) -> Result<Arc<dyn Sink>> + Send + Sync>;

/// Regex matching sink entries within an instance's metrics properties (`^sink\.(.+)\.(.+)$`),
/// matching `MetricsSystem.SINK_REGEX`.
pub static SINK_REGEX: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"^sink\.(.+)\.(.+)$").expect("valid SINK_REGEX"));

/// Regex matching static source entries within an instance's metrics properties
/// (`^org\.apache\.celeborn\.common\.metrics\.source\.(.+)\.(.+)$`),
/// matching `MetricsSystem.SOURCE_REGEX`.
pub static SOURCE_REGEX: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"^org\.apache\.celeborn\.common\.metrics\.source\.(.+)\.(.+)$")
        .expect("valid SOURCE_REGEX")
});

const PROMETHEUS_SERVLET_CLASS: &str = "org.apache.celeborn.common.metrics.sink.PrometheusServlet";
const JSON_SERVLET_CLASS: &str = "org.apache.celeborn.common.metrics.sink.JsonServlet";
const LOGGER_SINK_CLASS: &str = "org.apache.celeborn.common.metrics.sink.LoggerSink";
const CSV_SINK_CLASS: &str = "org.apache.celeborn.common.metrics.sink.CsvSink";

const DEFAULT_PROMETHEUS_PATH: &str = "/metrics/prometheus";
const DEFAULT_JSON_PATH: &str = "/metrics/json";
const DEFAULT_LOGGER_SCRAPE_INTERVAL_MS: i64 = 60_000;

fn current_timestamp_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis().min(i64::MAX as u128) as i64)
        .unwrap_or(0)
}

fn current_timestamp_secs() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0)
}

fn time_unit_to_duration(period: i32, unit: TimeUnit) -> Duration {
    let p = period.max(0) as u64;
    match unit {
        TimeUnit::Nanoseconds => Duration::from_nanos(p),
        TimeUnit::Microseconds => Duration::from_micros(p),
        TimeUnit::Milliseconds => Duration::from_millis(p),
        TimeUnit::Seconds => Duration::from_secs(p),
        TimeUnit::Minutes => Duration::from_secs(p.saturating_mul(60)),
        TimeUnit::Hours => Duration::from_secs(p.saturating_mul(3_600)),
        TimeUnit::Days => Duration::from_secs(p.saturating_mul(86_400)),
    }
}

// ============================================================================
// Background Scheduled Worker (Tokio-aware with std::thread fallback)
// ============================================================================

enum ScheduledHandle {
    Tokio {
        cancel: Arc<Notify>,
        handle: TokioJoinHandle<()>,
    },
    Thread {
        stop_signal: Arc<(StdMutex<bool>, Condvar)>,
        handle: Option<ThreadJoinHandle<()>>,
    },
}

impl ScheduledHandle {
    /// Spawns a periodic worker running `job` after an initial delay of `interval` and
    /// repeating every `interval`.
    ///
    /// When `fixed_rate` is `false`, uses fixed-delay semantics (sleeping `interval` after
    /// each execution completes, matching `ScheduledExecutorService.scheduleWithFixedDelay`).
    /// When `fixed_rate` is `true`, uses fixed-rate semantics (matching Dropwizard
    /// `ScheduledReporter.start`).
    fn spawn<F>(name: &str, interval: Duration, fixed_rate: bool, blocking: bool, job: F) -> Self
    where
        F: Fn() + Send + Sync + 'static,
    {
        let interval = interval.max(Duration::from_millis(1));
        let job = Arc::new(job);

        if let Ok(rt) = tokio::runtime::Handle::try_current() {
            let cancel = Arc::new(Notify::new());
            let cancel_clone = Arc::clone(&cancel);
            let handle = rt.spawn(async move {
                if fixed_rate {
                    let start = tokio::time::Instant::now() + interval;
                    let mut ticker = tokio::time::interval_at(start, interval);
                    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
                    loop {
                        tokio::select! {
                            biased;
                            _ = cancel_clone.notified() => break,
                            _ = ticker.tick() => {
                                if blocking {
                                    let job_clone = Arc::clone(&job);
                                    let _ = tokio::task::spawn_blocking(move || job_clone()).await;
                                } else {
                                    job();
                                }
                            }
                        }
                    }
                } else {
                    loop {
                        tokio::select! {
                            biased;
                            _ = cancel_clone.notified() => break,
                            _ = tokio::time::sleep(interval) => {
                                if blocking {
                                    let job_clone = Arc::clone(&job);
                                    let _ = tokio::task::spawn_blocking(move || job_clone()).await;
                                } else {
                                    job();
                                }
                            }
                        }
                    }
                }
            });
            Self::Tokio { cancel, handle }
        } else {
            let stop_signal = Arc::new((StdMutex::new(false), Condvar::new()));
            let signal_clone = Arc::clone(&stop_signal);
            let thread_name = name.to_string();
            let builder = std::thread::Builder::new().name(thread_name);
            let handle = builder
                .spawn(move || {
                    let (lock, cvar) = &*signal_clone;
                    loop {
                        let guard = match lock.lock() {
                            Ok(g) => g,
                            Err(poisoned) => poisoned.into_inner(),
                        };
                        if *guard {
                            break;
                        }
                        let (guard, _) = match cvar.wait_timeout(guard, interval) {
                            Ok(res) => res,
                            Err(poisoned) => poisoned.into_inner(),
                        };
                        if *guard {
                            break;
                        }
                        drop(guard);
                        job();
                    }
                })
                .ok();
            Self::Thread {
                stop_signal,
                handle,
            }
        }
    }

    fn stop(&mut self) {
        match self {
            Self::Tokio { cancel, handle } => {
                cancel.notify_waiters();
                handle.abort();
            }
            Self::Thread {
                stop_signal,
                handle,
            } => {
                let (lock, cvar) = &**stop_signal;
                {
                    let mut stopped = match lock.lock() {
                        Ok(g) => g,
                        Err(poisoned) => poisoned.into_inner(),
                    };
                    *stopped = true;
                }
                cvar.notify_all();
                if let Some(join) = handle.take() {
                    let _ = join.join();
                }
            }
        }
    }
}

impl Drop for ScheduledHandle {
    fn drop(&mut self) {
        self.stop();
    }
}

// ============================================================================
// Sink Trait
// ============================================================================

/// Metric sink lifecycle interface, matching `org.apache.celeborn.common.metrics.sink.Sink`.
pub trait Sink: Send + Sync {
    /// Starts periodic reporting or background scraping if applicable.
    fn start(&self);

    /// Stops periodic reporting or background scraping if applicable.
    fn stop(&self);

    /// Triggers an immediate report if supported by this sink.
    fn report(&self);
}

// ============================================================================
// ServletHandler & AbstractServlet
// ============================================================================

/// HTTP servlet handler descriptor returned by [`AbstractServlet`] and [`MetricsSystem`]
/// for mounting on the worker HTTP server (`celeborn-http`).
#[derive(Clone)]
pub struct ServletHandler {
    path: String,
    content_type: String,
    responder: Arc<dyn Fn() -> String + Send + Sync>,
}

impl fmt::Debug for ServletHandler {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ServletHandler")
            .field("path", &self.path)
            .field("content_type", &self.content_type)
            .finish()
    }
}

impl ServletHandler {
    /// Creates a new [`ServletHandler`] for `path` with the given MIME `content_type`
    /// and response generator `responder`.
    pub fn new<F>(path: impl Into<String>, content_type: impl Into<String>, responder: F) -> Self
    where
        F: Fn() -> String + Send + Sync + 'static,
    {
        Self {
            path: path.into(),
            content_type: content_type.into(),
            responder: Arc::new(responder),
        }
    }

    /// Returns the mounted URI path (e.g. `"/metrics/prometheus"` or `"/metrics/json"`).
    #[inline]
    pub fn path(&self) -> &str {
        &self.path
    }

    /// Returns the MIME content type without charset (e.g. `"text/plain"`, `"text/json"`).
    #[inline]
    pub fn content_type(&self) -> &str {
        &self.content_type
    }

    /// Returns the full `Content-Type` header value matching Celeborn's `HttpUtils`
    /// (`"<content_type>;charset=utf-8"`).
    pub fn content_type_with_charset(&self) -> String {
        format!("{};charset=utf-8", self.content_type)
    }

    /// Invokes the servlet responder to produce a fresh metrics snapshot payload.
    pub fn handle(&self) -> String {
        (self.responder)()
    }
}

/// Base trait for HTTP metrics servlets (`PrometheusServlet`, `JsonServlet`),
/// matching `org.apache.celeborn.common.metrics.sink.AbstractServlet`.
pub trait AbstractServlet: Sink {
    /// Returns the configured HTTP servlet path.
    fn servlet_path(&self) -> &str;

    /// Returns the current list of sources served by this servlet.
    fn sources(&self) -> Vec<Arc<dyn Source>>;

    /// Renders a metrics snapshot across all sources.
    ///
    /// Defaults to concatenating [`Source::get_metrics`] across all sources
    /// (Prometheus text exposition format), matching `AbstractServlet.getMetricsSnapshot`.
    fn get_metrics_snapshot(&self) -> String {
        let mut out = String::new();
        for source in self.sources() {
            out.push_str(&source.get_metrics());
        }
        out
    }

    /// Creates the [`ServletHandler`] for mounting this servlet on an HTTP server.
    fn create_servlet_handler(&self) -> ServletHandler;

    /// Returns all servlet handlers exposed by this servlet,
    /// matching `AbstractServlet.getHandlers(conf)`.
    fn get_handlers(&self, _conf: &CelebornConf) -> Vec<ServletHandler> {
        vec![self.create_servlet_handler()]
    }
}

// ============================================================================
// PrometheusServlet
// ============================================================================

/// Serves Celeborn metrics in Prometheus text exposition format (default `/metrics/prometheus`),
/// matching `org.apache.celeborn.common.metrics.sink.PrometheusServlet`.
#[derive(Clone)]
pub struct PrometheusServlet {
    property: Properties,
    registry: Arc<MetricRegistry>,
    sources: SharedSources,
    servlet_path: String,
}

impl fmt::Debug for PrometheusServlet {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PrometheusServlet")
            .field("servlet_path", &self.servlet_path)
            .field("source_count", &self.sources.read().len())
            .finish()
    }
}

impl PrometheusServlet {
    /// Creates a [`PrometheusServlet`] backed by a static list of `sources`.
    pub fn new(
        property: Properties,
        registry: Arc<MetricRegistry>,
        sources: Vec<Arc<dyn Source>>,
        servlet_path: impl Into<String>,
    ) -> Self {
        Self::with_shared_sources(
            property,
            registry,
            Arc::new(RwLock::new(sources)),
            servlet_path,
        )
    }

    /// Creates a [`PrometheusServlet`] sharing a live source list with [`MetricsSystem`].
    pub fn with_shared_sources(
        property: Properties,
        registry: Arc<MetricRegistry>,
        sources: SharedSources,
        servlet_path: impl Into<String>,
    ) -> Self {
        Self {
            property,
            registry,
            sources,
            servlet_path: servlet_path.into(),
        }
    }

    /// Returns the sink configuration properties.
    #[inline]
    pub fn property(&self) -> &Properties {
        &self.property
    }

    /// Returns the backing [`MetricRegistry`].
    #[inline]
    pub fn registry(&self) -> &Arc<MetricRegistry> {
        &self.registry
    }

    /// Renders all sources in Prometheus text exposition format.
    pub fn get_metrics_snapshot(&self) -> String {
        <Self as AbstractServlet>::get_metrics_snapshot(self)
    }
}

impl Sink for PrometheusServlet {
    fn start(&self) {}

    fn stop(&self) {}

    fn report(&self) {}
}

impl AbstractServlet for PrometheusServlet {
    #[inline]
    fn servlet_path(&self) -> &str {
        &self.servlet_path
    }

    fn sources(&self) -> Vec<Arc<dyn Source>> {
        self.sources.read().clone()
    }

    fn create_servlet_handler(&self) -> ServletHandler {
        let servlet = self.clone();
        ServletHandler::new(self.servlet_path.clone(), "text/plain", move || {
            servlet.get_metrics_snapshot()
        })
    }
}

// ============================================================================
// JsonServlet, JsonConverter & MetricData
// ============================================================================

/// Numeric metric value serialized inside [`MetricData`] JSON entries.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum MetricValue {
    Int(i64),
    UInt(u64),
    Float(f64),
}

impl From<i64> for MetricValue {
    #[inline]
    fn from(v: i64) -> Self {
        Self::Int(v)
    }
}

impl From<u64> for MetricValue {
    #[inline]
    fn from(v: u64) -> Self {
        Self::UInt(v)
    }
}

impl From<f64> for MetricValue {
    #[inline]
    fn from(v: f64) -> Self {
        Self::Float(v)
    }
}

impl From<GaugeValue> for MetricValue {
    #[inline]
    fn from(v: GaugeValue) -> Self {
        match v {
            GaugeValue::Int(i) => Self::Int(i),
            GaugeValue::UInt(u) => Self::UInt(u),
            GaugeValue::Float(f) => Self::Float(f),
        }
    }
}

/// JSON metric entry schema emitted by [`JsonServlet`],
/// matching `org.apache.celeborn.common.metrics.sink.MetricData`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MetricData {
    pub name: String,
    pub value: MetricValue,
    pub timestamp_ms: i64,
    pub label_names: Vec<String>,
    pub label_values: Vec<String>,
}

/// JSON serialization helper matching `org.apache.celeborn.common.metrics.sink.JsonConverter`.
pub struct JsonConverter;

impl JsonConverter {
    /// Serializes `value` as compact JSON.
    pub fn to_json<T: Serialize + ?Sized>(value: &T) -> Result<String> {
        serde_json::to_string(value)
            .map_err(|e| CelebornError::runtime(format!("failed to serialize metrics JSON: {e}")))
    }

    /// Serializes `value` as pretty-printed JSON.
    pub fn to_pretty_json<T: Serialize + ?Sized>(value: &T) -> Result<String> {
        serde_json::to_string_pretty(value).map_err(|e| {
            CelebornError::runtime(format!("failed to serialize pretty metrics JSON: {e}"))
        })
    }
}

/// Serves Celeborn metrics as a JSON array of [`MetricData`] objects (default `/metrics/json`),
/// matching `org.apache.celeborn.common.metrics.sink.JsonServlet`.
#[derive(Clone)]
pub struct JsonServlet {
    property: Properties,
    registry: Arc<MetricRegistry>,
    sources: SharedSources,
    servlet_path: String,
    json_pretty_enabled: bool,
}

impl fmt::Debug for JsonServlet {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("JsonServlet")
            .field("servlet_path", &self.servlet_path)
            .field("json_pretty_enabled", &self.json_pretty_enabled)
            .field("source_count", &self.sources.read().len())
            .finish()
    }
}

impl JsonServlet {
    /// Creates a [`JsonServlet`] backed by a static list of `sources`.
    pub fn new(
        property: Properties,
        registry: Arc<MetricRegistry>,
        sources: Vec<Arc<dyn Source>>,
        servlet_path: impl Into<String>,
        json_pretty_enabled: bool,
    ) -> Self {
        Self::with_shared_sources(
            property,
            registry,
            Arc::new(RwLock::new(sources)),
            servlet_path,
            json_pretty_enabled,
        )
    }

    /// Creates a [`JsonServlet`] sharing a live source list with [`MetricsSystem`].
    pub fn with_shared_sources(
        property: Properties,
        registry: Arc<MetricRegistry>,
        sources: SharedSources,
        servlet_path: impl Into<String>,
        json_pretty_enabled: bool,
    ) -> Self {
        Self {
            property,
            registry,
            sources,
            servlet_path: servlet_path.into(),
            json_pretty_enabled,
        }
    }

    /// Returns the sink configuration properties.
    #[inline]
    pub fn property(&self) -> &Properties {
        &self.property
    }

    /// Returns the backing [`MetricRegistry`].
    #[inline]
    pub fn registry(&self) -> &Arc<MetricRegistry> {
        &self.registry
    }

    /// Returns whether pretty-printed JSON output is enabled.
    #[inline]
    pub fn json_pretty_enabled(&self) -> bool {
        self.json_pretty_enabled
    }

    /// Renders all sources as a JSON array of [`MetricData`].
    pub fn get_metrics_snapshot(&self) -> String {
        <Self as AbstractServlet>::get_metrics_snapshot(self)
    }

    /// Collects [`MetricData`] entries from a single [`Source`], resetting timer reservoirs
    /// after snapshotting, matching `JsonServlet.getMetrics`.
    pub fn get_metrics(&self, source: &dyn Source) -> Vec<MetricData> {
        let mut metric_datas = Vec::new();
        let Some(abs_source) = source.as_abstract_source() else {
            warn!(
                "Source {} does not expose AbstractSource; skipping in JsonServlet",
                source.source_name()
            );
            return metric_datas;
        };

        for c in abs_source.counters() {
            self.record_counter(abs_source, &c, &mut metric_datas);
        }
        for g in abs_source.gauges() {
            self.record_gauge(abs_source, &g, &mut metric_datas);
        }
        for h in abs_source.histograms() {
            self.record_histogram(abs_source, &h, &mut metric_datas);
        }
        for t in abs_source.timers() {
            self.record_timer(abs_source, &t, &mut metric_datas);
            t.timer.reset_reservoir();
        }
        metric_datas
    }

    pub fn record_counter(
        &self,
        abs_source: &AbstractSource,
        nc: &NamedCounter,
        metric_datas: &mut Vec<MetricData>,
    ) {
        let timestamp_ms = current_timestamp_ms();
        let (label_names, label_values) = split_labels(&nc.labels);
        let data = MetricData {
            name: nc.name.clone(),
            value: MetricValue::Int(nc.counter.count()),
            timestamp_ms,
            label_names,
            label_values,
        };
        Self::update_inner_metrics(abs_source, data, metric_datas);
    }

    pub fn record_gauge(
        &self,
        abs_source: &AbstractSource,
        ng: &NamedGauge,
        metric_datas: &mut Vec<MetricData>,
    ) {
        let timestamp_ms = current_timestamp_ms();
        let (label_names, label_values) = split_labels(&ng.labels);
        let data = MetricData {
            name: ng.name.clone(),
            value: MetricValue::from(ng.gauge.value()),
            timestamp_ms,
            label_names,
            label_values,
        };
        Self::update_inner_metrics(abs_source, data, metric_datas);
    }

    pub fn record_histogram(
        &self,
        abs_source: &AbstractSource,
        nh: &NamedHistogram,
        metric_datas: &mut Vec<MetricData>,
    ) {
        let timestamp_ms = current_timestamp_ms();
        let (label_names, label_values) = split_labels(&nh.labels);
        let snapshot = nh.histogram.snapshot();

        Self::push_snapshot_entries(
            abs_source,
            &nh.name,
            nh.histogram.count(),
            &snapshot,
            timestamp_ms,
            &label_names,
            &label_values,
            metric_datas,
        );
    }

    pub fn record_timer(
        &self,
        abs_source: &AbstractSource,
        nt: &NamedTimer,
        metric_datas: &mut Vec<MetricData>,
    ) {
        let timestamp_ms = current_timestamp_ms();
        let (label_names, label_values) = split_labels(&nt.labels);
        let snapshot = nt.timer.snapshot();

        Self::push_snapshot_entries(
            abs_source,
            &nt.name,
            nt.timer.count(),
            &snapshot,
            timestamp_ms,
            &label_names,
            &label_values,
            metric_datas,
        );
    }

    #[allow(clippy::too_many_arguments)]
    fn push_snapshot_entries(
        abs_source: &AbstractSource,
        base_name: &str,
        count: i64,
        snapshot: &crate::metrics::core::Snapshot,
        timestamp_ms: i64,
        label_names: &[String],
        label_values: &[String],
        metric_datas: &mut Vec<MetricData>,
    ) {
        let entries: [(&str, MetricValue); 10] = [
            ("Count", MetricValue::Int(count)),
            (
                "Max",
                MetricValue::Float(report_nanos_as_millis(snapshot.max() as f64)),
            ),
            (
                "Mean",
                MetricValue::Float(report_nanos_as_millis(snapshot.mean())),
            ),
            (
                "Min",
                MetricValue::Float(report_nanos_as_millis(snapshot.min() as f64)),
            ),
            (
                "50thPercentile",
                MetricValue::Float(report_nanos_as_millis(snapshot.median())),
            ),
            (
                "75thPercentile",
                MetricValue::Float(report_nanos_as_millis(snapshot.p75())),
            ),
            (
                "95thPercentile",
                MetricValue::Float(report_nanos_as_millis(snapshot.p95())),
            ),
            (
                "98thPercentile",
                MetricValue::Float(report_nanos_as_millis(snapshot.p98())),
            ),
            (
                "99thPercentile",
                MetricValue::Float(report_nanos_as_millis(snapshot.p99())),
            ),
            (
                "999thPercentile",
                MetricValue::Float(report_nanos_as_millis(snapshot.p999())),
            ),
        ];

        for (suffix, value) in entries {
            let data = MetricData {
                name: format!("{base_name}_{suffix}"),
                value,
                timestamp_ms,
                label_names: label_names.to_vec(),
                label_values: label_values.to_vec(),
            };
            Self::update_inner_metrics(abs_source, data, metric_datas);
        }
    }

    fn update_inner_metrics(
        abs_source: &AbstractSource,
        metric_data: MetricData,
        metric_datas: &mut Vec<MetricData>,
    ) {
        if metric_datas.len() < abs_source.metrics_capacity() {
            metric_datas.push(metric_data);
        }
    }
}

fn split_labels(labels: &crate::metrics::core::Labels) -> (Vec<String>, Vec<String>) {
    let mut names = Vec::with_capacity(labels.len());
    let mut values = Vec::with_capacity(labels.len());
    for (k, v) in labels {
        names.push(k.clone());
        values.push(v.clone());
    }
    (names, values)
}

impl Sink for JsonServlet {
    fn start(&self) {}

    fn stop(&self) {}

    fn report(&self) {}
}

impl AbstractServlet for JsonServlet {
    #[inline]
    fn servlet_path(&self) -> &str {
        &self.servlet_path
    }

    fn sources(&self) -> Vec<Arc<dyn Source>> {
        self.sources.read().clone()
    }

    fn get_metrics_snapshot(&self) -> String {
        let mut metric_datas = Vec::new();
        for source in self.sources() {
            metric_datas.extend(self.get_metrics(source.as_ref()));
        }

        let serialized = if self.json_pretty_enabled {
            JsonConverter::to_pretty_json(&metric_datas)
        } else {
            JsonConverter::to_json(&metric_datas)
        };

        match serialized {
            Ok(json) => json,
            Err(err) => {
                error!("failed to get json data for metrics: {err}");
                "[]".to_string()
            }
        }
    }

    fn create_servlet_handler(&self) -> ServletHandler {
        let servlet = self.clone();
        ServletHandler::new(self.servlet_path.clone(), "text/json", move || {
            servlet.get_metrics_snapshot()
        })
    }
}

// ============================================================================
// CsvSink
// ============================================================================

/// Periodic CSV metrics reporter writing one `<metric>.csv` file per metric under `directory`,
/// matching `org.apache.celeborn.common.metrics.sink.CsvSink` and Dropwizard `CsvReporter`.
pub struct CsvSink {
    property: Properties,
    registry: Arc<MetricRegistry>,
    poll_period: i32,
    poll_unit: TimeUnit,
    poll_dir: PathBuf,
    write_lock: Arc<Mutex<()>>,
    worker: Mutex<Option<ScheduledHandle>>,
}

impl fmt::Debug for CsvSink {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CsvSink")
            .field("poll_period", &self.poll_period)
            .field("poll_unit", &self.poll_unit)
            .field("poll_dir", &self.poll_dir)
            .finish()
    }
}

impl Drop for CsvSink {
    fn drop(&mut self) {
        self.stop();
    }
}

impl CsvSink {
    pub const CSV_KEY_PERIOD: &'static str = "period";
    pub const CSV_KEY_UNIT: &'static str = "unit";
    pub const CSV_KEY_DIR: &'static str = "directory";

    pub const CSV_DEFAULT_PERIOD: i32 = 10;
    pub const CSV_DEFAULT_UNIT: &'static str = "SECONDS";
    pub const CSV_DEFAULT_DIR: &'static str = "/tmp/";

    /// Creates a new [`CsvSink`] from sink `property` map and `registry`.
    ///
    /// Validates that the configured polling interval is at least 1 second via
    /// [`MetricsUtils::check_minimal_polling_period`].
    pub fn new(property: Properties, registry: Arc<MetricRegistry>) -> Result<Self> {
        let poll_period = match property.get(Self::CSV_KEY_PERIOD) {
            Some(s) => s.trim().parse::<i32>().map_err(|e| {
                CelebornError::InvalidConfig(format!("Invalid CsvSink period '{s}': {e}"))
            })?,
            None => Self::CSV_DEFAULT_PERIOD,
        };

        let poll_unit = match property.get(Self::CSV_KEY_UNIT) {
            Some(s) => MetricsUtils::parse_time_unit(s)?,
            None => MetricsUtils::parse_time_unit(Self::CSV_DEFAULT_UNIT)?,
        };

        MetricsUtils::check_minimal_polling_period(poll_unit, poll_period)?;

        let poll_dir = match property.get(Self::CSV_KEY_DIR) {
            Some(s) if !s.trim().is_empty() => PathBuf::from(s.trim()),
            _ => PathBuf::from(Self::CSV_DEFAULT_DIR),
        };

        Ok(Self {
            property,
            registry,
            poll_period,
            poll_unit,
            poll_dir,
            write_lock: Arc::new(Mutex::new(())),
            worker: Mutex::new(None),
        })
    }

    #[inline]
    pub fn property(&self) -> &Properties {
        &self.property
    }

    #[inline]
    pub fn registry(&self) -> &Arc<MetricRegistry> {
        &self.registry
    }

    #[inline]
    pub fn poll_period(&self) -> i32 {
        self.poll_period
    }

    #[inline]
    pub fn poll_unit(&self) -> TimeUnit {
        self.poll_unit
    }

    #[inline]
    pub fn poll_dir(&self) -> &Path {
        &self.poll_dir
    }

    #[inline]
    pub fn poll_interval(&self) -> Duration {
        time_unit_to_duration(self.poll_period, self.poll_unit)
    }

    fn report_to_dir(registry: &MetricRegistry, poll_dir: &Path, write_lock: &Mutex<()>) {
        let _guard = write_lock.lock();
        if let Err(err) = fs::create_dir_all(poll_dir) {
            warn!(
                "Failed to ensure CsvSink directory '{}': {err}",
                poll_dir.display()
            );
            return;
        }

        let timestamp = current_timestamp_secs();
        let metrics = registry.snapshot_metrics();

        for (name, metric) in metrics {
            let (header, row) = match metric {
                Metric::Gauge(g) => (
                    "t,value",
                    format!("{timestamp},{}", format_gauge_csv(g.value())),
                ),
                Metric::Counter(c) => ("t,count", format!("{timestamp},{}", c.count())),
                Metric::Histogram(h) => {
                    let s = h.snapshot();
                    (
                        "t,count,max,mean,min,stddev,p50,p75,p95,p98,p99,p999",
                        format!(
                            "{timestamp},{},{},{:.6},{},{:.6},{:.6},{:.6},{:.6},{:.6},{:.6},{:.6}",
                            h.count(),
                            s.max(),
                            s.mean(),
                            s.min(),
                            s.std_dev(),
                            s.median(),
                            s.p75(),
                            s.p95(),
                            s.p98(),
                            s.p99(),
                            s.p999(),
                        ),
                    )
                }
                Metric::Meter(m) => (
                    "t,count,mean_rate,m1_rate,m5_rate,m15_rate,rate_unit",
                    format!(
                        "{timestamp},{},{:.6},{:.6},{:.6},{:.6},events/second",
                        m.count(),
                        m.mean_rate(),
                        m.one_minute_rate(),
                        m.five_minute_rate(),
                        m.fifteen_minute_rate(),
                    ),
                ),
                Metric::Timer(t) => {
                    let s = t.snapshot();
                    let to_ms = |v: f64| v / 1_000_000.0;
                    (
                        "t,count,max,mean,min,stddev,p50,p75,p95,p98,p99,p999,mean_rate,m1_rate,m5_rate,m15_rate,rate_unit,duration_unit",
                        format!(
                            "{timestamp},{},{:.6},{:.6},{:.6},{:.6},{:.6},{:.6},{:.6},{:.6},{:.6},{:.6},{:.6},{:.6},{:.6},{:.6},calls/second,milliseconds",
                            t.count(),
                            to_ms(s.max() as f64),
                            to_ms(s.mean()),
                            to_ms(s.min() as f64),
                            to_ms(s.std_dev()),
                            to_ms(s.median()),
                            to_ms(s.p75()),
                            to_ms(s.p95()),
                            to_ms(s.p98()),
                            to_ms(s.p99()),
                            to_ms(s.p999()),
                            t.mean_rate(),
                            t.one_minute_rate(),
                            t.five_minute_rate(),
                            t.fifteen_minute_rate(),
                        ),
                    )
                }
            };

            let file_path = poll_dir.join(format!("{}.csv", sanitize_csv_filename(&name)));
            if let Err(err) = append_csv_line(&file_path, header, &row) {
                warn!(
                    "Error writing CSV metrics to '{}': {err}",
                    file_path.display()
                );
            }
        }
    }
}

fn format_gauge_csv(value: GaugeValue) -> String {
    match value {
        GaugeValue::Int(v) => v.to_string(),
        GaugeValue::UInt(v) => v.to_string(),
        GaugeValue::Float(v) => format!("{v}"),
    }
}

fn sanitize_csv_filename(name: &str) -> String {
    let sanitized: String = name
        .chars()
        .map(|c| match c {
            '/' | '\\' | '\0' => '_',
            other => other,
        })
        .collect();
    if sanitized.is_empty() || sanitized == "." || sanitized == ".." {
        "_metric".to_string()
    } else {
        sanitized.replace("..", "__")
    }
}

fn append_csv_line(path: &Path, header: &str, row: &str) -> std::io::Result<()> {
    let needs_header = match fs::metadata(path) {
        Ok(meta) => meta.len() == 0,
        Err(_) => true,
    };

    let mut file = OpenOptions::new().create(true).append(true).open(path)?;
    if needs_header {
        writeln!(file, "{header}")?;
    }
    writeln!(file, "{row}")?;
    file.flush()
}

impl Sink for CsvSink {
    fn start(&self) {
        let mut slot = self.worker.lock();
        if slot.is_some() {
            return;
        }
        let registry = Arc::clone(&self.registry);
        let poll_dir = self.poll_dir.clone();
        let write_lock = Arc::clone(&self.write_lock);
        let interval = self.poll_interval();
        *slot = Some(ScheduledHandle::spawn(
            "metrics-csv-reporter",
            interval,
            true,
            true,
            move || {
                Self::report_to_dir(&registry, &poll_dir, &write_lock);
            },
        ));
    }

    fn stop(&self) {
        let handle = self.worker.lock().take();
        if let Some(mut h) = handle {
            h.stop();
        }
    }

    fn report(&self) {
        Self::report_to_dir(&self.registry, &self.poll_dir, &self.write_lock);
    }
}

// ============================================================================
// LoggerSink
// ============================================================================

/// Background metrics scraper sink that periodically invokes [`Source::get_metrics`]
/// so `AbstractSource` timer queues do not grow unboundedly, and optionally logs scraped
/// payloads at `INFO` level, matching `org.apache.celeborn.common.metrics.sink.LoggerSink`.
pub struct LoggerSink {
    sources: SharedSources,
    scrape_output_enabled: bool,
    scrape_interval_ms: i64,
    worker: Mutex<Option<ScheduledHandle>>,
}

impl fmt::Debug for LoggerSink {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("LoggerSink")
            .field("scrape_output_enabled", &self.scrape_output_enabled)
            .field("scrape_interval_ms", &self.scrape_interval_ms)
            .field("source_count", &self.sources.read().len())
            .finish()
    }
}

impl Drop for LoggerSink {
    fn drop(&mut self) {
        self.stop();
    }
}

impl LoggerSink {
    /// Creates a [`LoggerSink`] backed by a static list of `sources` and `conf`.
    pub fn new(sources: Vec<Arc<dyn Source>>, conf: &CelebornConf) -> Self {
        Self::with_shared_sources(Arc::new(RwLock::new(sources)), conf)
    }

    /// Creates a [`LoggerSink`] sharing a live source list with [`MetricsSystem`].
    pub fn with_shared_sources(sources: SharedSources, conf: &CelebornConf) -> Self {
        let scrape_output_enabled = conf
            .metrics_logger_sink_scrape_output_enabled()
            .unwrap_or(false);
        let scrape_interval_ms = conf
            .metrics_logger_sink_scrape_interval()
            .unwrap_or(DEFAULT_LOGGER_SCRAPE_INTERVAL_MS);
        Self {
            sources,
            scrape_output_enabled,
            scrape_interval_ms,
            worker: Mutex::new(None),
        }
    }

    /// Returns whether scraped metrics output logging is enabled.
    #[inline]
    pub fn scrape_output_enabled(&self) -> bool {
        self.scrape_output_enabled
    }

    /// Returns the configured scrape interval in milliseconds.
    #[inline]
    pub fn scrape_interval_ms(&self) -> i64 {
        self.scrape_interval_ms
    }

    /// Executes one scrape pass across all registered sources, draining queued timer metrics.
    pub fn scrape_once(&self) {
        Self::scrape_sources(&self.sources, self.scrape_output_enabled);
    }

    fn scrape_sources(sources: &SharedSources, output_enabled: bool) {
        let snapshot = sources.read().clone();
        for source in snapshot {
            // Calling `source.get_metrics()` drains the `timer_metrics` queue and resets
            // sliding-window reservoirs so memory stays bounded even without external scrapes.
            let metrics_data = source.get_metrics();
            if output_enabled {
                info!(
                    "Source {} scraped metrics: {}",
                    source.source_name(),
                    metrics_data
                );
            }
        }
    }
}

impl Sink for LoggerSink {
    fn start(&self) {
        let mut slot = self.worker.lock();
        if slot.is_some() {
            return;
        }
        let sources = Arc::clone(&self.sources);
        let output_enabled = self.scrape_output_enabled;
        let interval = Duration::from_millis(self.scrape_interval_ms.max(1) as u64);
        *slot = Some(ScheduledHandle::spawn(
            "metrics-scrape-thread",
            interval,
            false,
            false,
            move || {
                Self::scrape_sources(&sources, output_enabled);
            },
        ));
    }

    fn stop(&self) {
        let handle = self.worker.lock().take();
        if let Some(mut h) = handle {
            h.stop();
        }
    }

    fn report(&self) {}
}

// ============================================================================
// MetricsSystem
// ============================================================================

/// Coordinates Celeborn metric sources, registries, periodic sinks (`CsvSink`, `LoggerSink`),
/// and HTTP metrics servlets (`PrometheusServlet`, `JsonServlet`),
/// matching `org.apache.celeborn.common.metrics.MetricsSystem`.
pub struct MetricsSystem {
    instance: String,
    conf: CelebornConf,
    metrics_config: MetricsConfig,
    sinks: RwLock<Vec<Arc<dyn Sink>>>,
    sources: SharedSources,
    registry: Arc<MetricRegistry>,
    prometheus_servlet_path: String,
    json_servlet_path: String,
    prometheus_servlet: RwLock<Option<PrometheusServlet>>,
    json_servlet: RwLock<Option<JsonServlet>>,
    source_factories: RwLock<HashMap<String, SourceFactory>>,
    sink_factories: RwLock<HashMap<String, SinkFactory>>,
    lifecycle_lock: Mutex<()>,
    running: AtomicBool,
}

impl fmt::Debug for MetricsSystem {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("MetricsSystem")
            .field("instance", &self.instance)
            .field("running", &self.is_running())
            .field("source_count", &self.sources.read().len())
            .field("sink_count", &self.sinks.read().len())
            .field(
                "has_prometheus_servlet",
                &self.prometheus_servlet.read().is_some(),
            )
            .field("has_json_servlet", &self.json_servlet.read().is_some())
            .finish()
    }
}

impl Drop for MetricsSystem {
    fn drop(&mut self) {
        if self.running.load(Ordering::Acquire) {
            self.stop();
        }
    }
}

impl MetricsSystem {
    /// Creates a new [`MetricsSystem`] for `instance` (e.g. `"worker"` or `"master"`)
    /// and initializes its [`MetricsConfig`].
    pub fn new(instance: impl Into<String>, conf: CelebornConf) -> Self {
        let mut metrics_config = MetricsConfig::new(conf.clone());
        metrics_config.initialize();

        let prometheus_servlet_path = conf
            .metrics_prometheus_path()
            .unwrap_or_else(|_| DEFAULT_PROMETHEUS_PATH.to_string());
        let json_servlet_path = conf
            .metrics_json_path()
            .unwrap_or_else(|_| DEFAULT_JSON_PATH.to_string());

        Self {
            instance: instance.into(),
            conf,
            metrics_config,
            sinks: RwLock::new(Vec::new()),
            sources: Arc::new(RwLock::new(Vec::new())),
            registry: Arc::new(MetricRegistry::new()),
            prometheus_servlet_path,
            json_servlet_path,
            prometheus_servlet: RwLock::new(None),
            json_servlet: RwLock::new(None),
            source_factories: RwLock::new(HashMap::new()),
            sink_factories: RwLock::new(HashMap::new()),
            lifecycle_lock: Mutex::new(()),
            running: AtomicBool::new(false),
        }
    }

    /// Factory constructor matching `MetricsSystem.createMetricsSystem(instance, conf)`.
    pub fn create_metrics_system(instance: impl Into<String>, conf: CelebornConf) -> Self {
        Self::new(instance, conf)
    }

    /// Validates that `(poll_period, poll_unit)` meets the 1-second minimum polling period,
    /// matching `MetricsSystem.checkMinimalPollingPeriod`.
    pub fn check_minimal_polling_period(poll_unit: TimeUnit, poll_period: i32) -> Result<()> {
        MetricsUtils::check_minimal_polling_period(poll_unit, poll_period)
    }

    /// Returns the metrics instance name (e.g. `"worker"`).
    #[inline]
    pub fn instance(&self) -> &str {
        &self.instance
    }

    /// Returns whether this [`MetricsSystem`] is currently running.
    #[inline]
    pub fn is_running(&self) -> bool {
        self.running.load(Ordering::Acquire)
    }

    /// Alias for [`MetricsSystem::is_running`] matching Scala's `metricsSystem.running`.
    #[inline]
    pub fn running(&self) -> bool {
        self.is_running()
    }

    /// Returns the root [`MetricRegistry`].
    #[inline]
    pub fn registry(&self) -> &Arc<MetricRegistry> {
        &self.registry
    }

    /// Returns the initialized [`MetricsConfig`].
    #[inline]
    pub fn metrics_config(&self) -> &MetricsConfig {
        &self.metrics_config
    }

    /// Returns the configured Prometheus HTTP servlet path.
    #[inline]
    pub fn prometheus_servlet_path(&self) -> &str {
        &self.prometheus_servlet_path
    }

    /// Returns the configured JSON HTTP servlet path.
    #[inline]
    pub fn json_servlet_path(&self) -> &str {
        &self.json_servlet_path
    }

    /// Returns a clone of the configured [`PrometheusServlet`], if registered.
    pub fn prometheus_servlet(&self) -> Option<PrometheusServlet> {
        self.prometheus_servlet.read().clone()
    }

    /// Returns a clone of the configured [`JsonServlet`], if registered.
    pub fn json_servlet(&self) -> Option<JsonServlet> {
        self.json_servlet.read().clone()
    }

    /// Returns a snapshot of the registered active [`Sink`] instances.
    pub fn sinks(&self) -> Vec<Arc<dyn Sink>> {
        self.sinks.read().clone()
    }

    /// Returns a snapshot of all registered [`Source`] instances.
    pub fn sources(&self) -> Vec<Arc<dyn Source>> {
        self.sources.read().clone()
    }

    /// Registers a custom factory for static sources configured in `metrics.properties`.
    pub fn register_source_factory(&self, class_name: impl Into<String>, factory: SourceFactory) {
        self.source_factories
            .write()
            .insert(class_name.into(), factory);
    }

    /// Registers a custom factory for sinks configured in `metrics.properties`.
    pub fn register_sink_factory(&self, class_name: impl Into<String>, factory: SinkFactory) {
        self.sink_factories
            .write()
            .insert(class_name.into(), factory);
    }

    /// Returns HTTP servlet handlers for all configured servlets (`PrometheusServlet`,
    /// `JsonServlet`), matching `MetricsSystem.getServletContextHandlers`.
    ///
    /// Returns an error if the [`MetricsSystem`] is not currently running.
    pub fn get_servlet_handlers(&self) -> Result<Vec<ServletHandler>> {
        if !self.is_running() {
            return Err(CelebornError::InvalidConfig(
                "Can only call getServletHandlers on a running MetricsSystem".to_string(),
            ));
        }

        let mut handlers = Vec::new();
        if let Some(prom) = self.prometheus_servlet.read().as_ref() {
            handlers.extend(prom.get_handlers(&self.conf));
        }
        if let Some(json) = self.json_servlet.read().as_ref() {
            handlers.extend(json.get_handlers(&self.conf));
        }
        Ok(handlers)
    }

    /// Renders Prometheus text exposition directly from all registered sources, using the
    /// configured [`PrometheusServlet`] when present.
    pub fn get_prometheus_metrics(&self) -> String {
        if let Some(prom) = self.prometheus_servlet.read().as_ref() {
            return prom.get_metrics_snapshot();
        }
        let mut out = String::new();
        for source in self.sources() {
            out.push_str(&source.get_metrics());
        }
        out
    }

    /// Renders JSON metrics directly from all registered sources, using the configured
    /// [`JsonServlet`] when present.
    pub fn get_json_metrics(&self) -> String {
        if let Some(json) = self.json_servlet.read().as_ref() {
            return json.get_metrics_snapshot();
        }
        let pretty = self.conf.metrics_json_pretty_enabled().unwrap_or(true);
        let temporary = JsonServlet::with_shared_sources(
            Properties::new(),
            Arc::clone(&self.registry),
            Arc::clone(&self.sources),
            self.json_servlet_path.clone(),
            pretty,
        );
        temporary.get_metrics_snapshot()
    }

    /// Starts the [`MetricsSystem`], registering configured static sources and sinks and
    /// starting all periodic sinks (equivalent to `start(registerStaticSources = true)`).
    pub fn start(&self) -> Result<()> {
        self.start_with_options(true)
    }

    /// Starts the [`MetricsSystem`], optionally registering static sources from
    /// `metrics.properties`, matching `MetricsSystem.start(registerStaticSources)`.
    pub fn start_with_options(&self, register_static_sources: bool) -> Result<()> {
        let _lifecycle = self.lifecycle_lock.lock();
        if self.running.load(Ordering::Acquire) {
            return Err(CelebornError::InvalidConfig(
                "Attempting to start a MetricsSystem that is already running".to_string(),
            ));
        }

        // Reset previous sinks/servlets if restarting after a prior stop.
        self.sinks.write().clear();
        *self.prometheus_servlet.write() = None;
        *self.json_servlet.write() = None;

        if register_static_sources {
            self.register_sources();
        }

        if let Err(err) = self.register_sinks() {
            self.sinks.write().clear();
            *self.prometheus_servlet.write() = None;
            *self.json_servlet.write() = None;
            return Err(err);
        }

        self.running.store(true, Ordering::Release);
        let active_sinks = self.sinks.read().clone();
        for sink in active_sinks {
            sink.start();
        }
        Ok(())
    }

    /// Stops all active sinks and marks the [`MetricsSystem`] as stopped.
    pub fn stop(&self) {
        let _lifecycle = self.lifecycle_lock.lock();
        if self.running.load(Ordering::Acquire) {
            let active_sinks = self.sinks.read().clone();
            for sink in active_sinks {
                sink.stop();
            }
        } else {
            warn!("Stopping a MetricsSystem that is not running");
        }
        self.running.store(false, Ordering::Release);
    }

    /// Triggers an immediate [`Sink::report`] on all active sinks.
    pub fn report(&self) {
        let active_sinks = self.sinks.read().clone();
        for sink in active_sinks {
            sink.report();
        }
    }

    fn build_registry_name(source: &dyn Source) -> String {
        MetricRegistry::name(source.source_name(), &[])
    }

    /// Returns all registered sources whose `source_name()` equals `source_name`.
    pub fn get_sources_by_name(&self, source_name: &str) -> Vec<Arc<dyn Source>> {
        self.sources
            .read()
            .iter()
            .filter(|s| s.source_name() == source_name)
            .cloned()
            .collect()
    }

    /// Registers `source` and attaches its backing [`MetricRegistry`] under `source.source_name()`.
    pub fn register_source(&self, source: Arc<dyn Source>) {
        let reg_name = Self::build_registry_name(source.as_ref());
        let child_registry = Arc::clone(source.metric_registry());
        self.sources.write().push(source);
        if let Err(err) = self.registry.register_registry(reg_name, child_registry) {
            info!("Metrics already registered: {err}");
        }
    }

    /// Unregisters `source` and removes its metrics from the root [`MetricRegistry`].
    pub fn remove_source(&self, source: &Arc<dyn Source>) {
        self.sources.write().retain(|s| !Arc::ptr_eq(s, source));
        let reg_name = Self::build_registry_name(source.as_ref());
        self.registry
            .remove_matching(|name| name.starts_with(&reg_name));
    }

    fn register_sources(&self) {
        let inst_config = self.metrics_config.get_instance(&self.instance);
        let source_configs = MetricsConfig::sub_properties(&inst_config, &SOURCE_REGEX);
        let mut sorted: Vec<(String, Properties)> = source_configs.into_iter().collect();
        sorted.sort_by(|a, b| a.0.cmp(&b.0));

        for (_name, props) in sorted {
            let Some(class_path) = props.get("class") else {
                continue;
            };
            let factory = self.source_factories.read().get(class_path).cloned();
            if let Some(factory) = factory {
                match factory(&props) {
                    Ok(source) => self.register_source(source),
                    Err(err) => {
                        error!("Source class {class_path} cannot be instantiated: {err}");
                    }
                }
            } else {
                error!("Source class {class_path} cannot be instantiated");
            }
        }
    }

    fn register_sinks(&self) -> Result<()> {
        let inst_config = self.metrics_config.get_instance(&self.instance);
        let sink_configs = MetricsConfig::sub_properties(&inst_config, &SINK_REGEX);
        let mut sorted: Vec<(String, Properties)> = sink_configs.into_iter().collect();
        sorted.sort_by(|a, b| a.0.cmp(&b.0));

        for (sink_name, props) in sorted {
            let Some(class_path) = props.get("class").cloned() else {
                continue;
            };
            let class_path = class_path.trim().to_string();
            if class_path.is_empty() {
                continue;
            }

            if sink_name == "prometheusServlet" {
                if class_path != PROMETHEUS_SERVLET_CLASS && class_path != "PrometheusServlet" {
                    error!("Sink class {class_path} cannot be instantiated");
                    return Err(CelebornError::InvalidConfig(format!(
                        "Sink class {class_path} cannot be instantiated for prometheusServlet"
                    )));
                }
                let servlet = PrometheusServlet::with_shared_sources(
                    props,
                    Arc::clone(&self.registry),
                    Arc::clone(&self.sources),
                    self.prometheus_servlet_path.clone(),
                );
                *self.prometheus_servlet.write() = Some(servlet);
            } else if sink_name == "jsonServlet" {
                if class_path != JSON_SERVLET_CLASS && class_path != "JsonServlet" {
                    error!("Sink class {class_path} cannot be instantiated");
                    return Err(CelebornError::InvalidConfig(format!(
                        "Sink class {class_path} cannot be instantiated for jsonServlet"
                    )));
                }
                let pretty = self.conf.metrics_json_pretty_enabled().unwrap_or(true);
                let servlet = JsonServlet::with_shared_sources(
                    props,
                    Arc::clone(&self.registry),
                    Arc::clone(&self.sources),
                    self.json_servlet_path.clone(),
                    pretty,
                );
                *self.json_servlet.write() = Some(servlet);
            } else if sink_name == "loggerSink" {
                if class_path != LOGGER_SINK_CLASS && class_path != "LoggerSink" {
                    error!("Sink class {class_path} cannot be instantiated");
                    return Err(CelebornError::InvalidConfig(format!(
                        "Sink class {class_path} cannot be instantiated for loggerSink"
                    )));
                }
                let sink = LoggerSink::with_shared_sources(Arc::clone(&self.sources), &self.conf);
                self.sinks.write().push(Arc::new(sink));
            } else if class_path == CSV_SINK_CLASS || class_path == "CsvSink" {
                match CsvSink::new(props, Arc::clone(&self.registry)) {
                    Ok(sink) => self.sinks.write().push(Arc::new(sink)),
                    Err(err) => {
                        error!("Sink class {class_path} cannot be instantiated: {err}");
                        return Err(err);
                    }
                }
            } else {
                let factory = self.sink_factories.read().get(&class_path).cloned();
                if let Some(factory) = factory {
                    match factory(props, Arc::clone(&self.registry)) {
                        Ok(sink) => self.sinks.write().push(sink),
                        Err(err) => {
                            error!("Sink class {class_path} cannot be instantiated: {err}");
                            return Err(err);
                        }
                    }
                } else {
                    error!("Sink class {class_path} cannot be instantiated");
                    return Err(CelebornError::InvalidConfig(format!(
                        "Sink class {class_path} cannot be instantiated"
                    )));
                }
            }
        }

        Ok(())
    }
}

// ============================================================================
// Tests
// ============================================================================

#[cfg(test)]
mod tests {
    use super::*;
    use crate::metrics::core::{Labels, Role};
    use std::sync::atomic::AtomicUsize;
    use tempfile::TempDir;

    fn test_conf() -> CelebornConf {
        let conf = CelebornConf::new();
        conf.set("celeborn.worker.http.port", "9096").unwrap();
        conf
    }

    fn populated_source(conf: &CelebornConf, name: &str) -> Arc<AbstractSource> {
        let source = Arc::new(AbstractSource::new(conf, Role::WORKER, name));
        source.add_counter("ActiveConnectionCount");
        source.inc_counter("ActiveConnectionCount", 5);

        let mut app_labels = Labels::new();
        app_labels.insert("applicationId".to_string(), "app-1".to_string());
        source.add_counter_with_labels("ActiveConnectionCount", app_labels.clone());
        source.inc_counter_with_labels("ActiveConnectionCount", 2, &app_labels);

        source.add_gauge("ActiveSlotsCount", || 11i64);
        source.add_histogram("PartitionFileSize");
        source.update_histogram("PartitionFileSize", 2_000_000);
        source.update_histogram("PartitionFileSize", 4_000_000);

        source.add_meter("WriteMeter", || 42i64);

        source.update_timer("CommitFilesTime", 12_500_000);
        source.update_timer("CommitFilesTime", 27_500_000);
        source
    }

    #[test]
    fn prometheus_servlet_renders_text_exposition_and_handler() {
        let conf = test_conf();
        let src = populated_source(&conf, "worker");
        let registry = Arc::new(MetricRegistry::new());
        let servlet = PrometheusServlet::new(
            Properties::new(),
            registry,
            vec![src.clone() as Arc<dyn Source>],
            "/metrics/prometheus",
        );

        let handlers = servlet.get_handlers(&conf);
        assert_eq!(handlers.len(), 1);
        assert_eq!(handlers[0].path(), "/metrics/prometheus");
        assert_eq!(handlers[0].content_type(), "text/plain");
        assert_eq!(
            handlers[0].content_type_with_charset(),
            "text/plain;charset=utf-8"
        );

        let payload = handlers[0].handle();
        assert!(payload.contains("# HELP metrics_ActiveConnectionCount_Count\n"));
        assert!(payload.contains("# TYPE metrics_ActiveConnectionCount_Count counter\n"));
        assert!(payload.contains(r#"applicationId="app-1""#));
        assert!(payload.contains("# TYPE metrics_ActiveSlotsCount_Value gauge\n"));
        assert!(payload.contains("# TYPE metrics_CommitFilesTime_Max gauge\n"));
        assert!(payload.contains("} 27.5 "));

        // Sink lifecycle hooks are safe no-ops on servlets.
        servlet.start();
        servlet.report();
        servlet.stop();
    }

    #[test]
    fn json_servlet_renders_metric_data_resets_timers_and_respects_capacity() {
        let conf = test_conf();
        let src = populated_source(&conf, "worker");
        let registry = Arc::new(MetricRegistry::new());

        let compact = JsonServlet::new(
            Properties::new(),
            Arc::clone(&registry),
            vec![src.clone() as Arc<dyn Source>],
            "/metrics/json",
            false,
        );

        let handler = compact.create_servlet_handler();
        assert_eq!(handler.path(), "/metrics/json");
        assert_eq!(handler.content_type(), "text/json");
        assert_eq!(
            handler.content_type_with_charset(),
            "text/json;charset=utf-8"
        );

        let json_str = handler.handle();
        assert!(
            !json_str.contains('\n'),
            "compact JSON should be single-line"
        );

        let parsed: Vec<MetricData> = serde_json::from_str(&json_str).unwrap();
        // 2 counters + 1 gauge + 10 histogram entries + 10 timer entries = 23 entries
        assert_eq!(parsed.len(), 23);

        let active_slots = parsed
            .iter()
            .find(|m| m.name == "ActiveSlotsCount")
            .expect("ActiveSlotsCount present");
        assert_eq!(active_slots.value, MetricValue::Int(11));
        assert_eq!(
            active_slots.label_names.len(),
            active_slots.label_values.len()
        );
        assert!(active_slots.label_names.contains(&"role".to_string()));
        assert!(active_slots.label_values.contains(&"Worker".to_string()));

        let commit_count = parsed
            .iter()
            .find(|m| m.name == "CommitFilesTime_Count")
            .expect("CommitFilesTime_Count present");
        assert_eq!(commit_count.value, MetricValue::Int(2));

        let commit_max = parsed
            .iter()
            .find(|m| m.name == "CommitFilesTime_Max")
            .expect("CommitFilesTime_Max present");
        assert_eq!(commit_max.value, MetricValue::Float(27.5));

        let commit_min = parsed
            .iter()
            .find(|m| m.name == "CommitFilesTime_Min")
            .expect("CommitFilesTime_Min present");
        assert_eq!(commit_min.value, MetricValue::Float(12.5));

        let hist_max = parsed
            .iter()
            .find(|m| m.name == "PartitionFileSize_Max")
            .expect("PartitionFileSize_Max present");
        assert_eq!(hist_max.value, MetricValue::Float(4.0));

        // Timer reservoir must have been reset by JsonServlet.get_metrics.
        let timer = src.get_timer("CommitFilesTime", &Labels::new()).unwrap();
        assert_eq!(timer.timer.count(), 2);
        assert!(timer.timer.snapshot().is_empty());

        // Verify pretty-printing.
        let pretty = JsonServlet::new(
            Properties::new(),
            registry,
            vec![src as Arc<dyn Source>],
            "/metrics/json",
            true,
        );
        let pretty_json = pretty.get_metrics_snapshot();
        assert!(pretty_json.contains('\n'));
        let parsed_pretty: Vec<MetricData> = serde_json::from_str(&pretty_json).unwrap();
        assert_eq!(parsed_pretty.len(), 23);

        // Verify capacity cap per source.
        let cap_conf = test_conf();
        cap_conf.set("celeborn.metrics.capacity", "3").unwrap();
        let cap_src = populated_source(&cap_conf, "worker");
        let cap_servlet = JsonServlet::new(
            Properties::new(),
            Arc::new(MetricRegistry::new()),
            vec![cap_src as Arc<dyn Source>],
            "/metrics/json",
            false,
        );
        let capped: Vec<MetricData> =
            serde_json::from_str(&cap_servlet.get_metrics_snapshot()).unwrap();
        assert_eq!(capped.len(), 3);
    }

    #[test]
    fn csv_sink_validates_polling_period_and_writes_csv_files() {
        let dir = TempDir::new().unwrap();
        let registry = Arc::new(MetricRegistry::new());

        // Invalid period (< 1 second) rejected.
        let mut bad_props = Properties::new();
        bad_props.insert("period".to_string(), "500".to_string());
        bad_props.insert("unit".to_string(), "MILLISECONDS".to_string());
        bad_props.insert(
            "directory".to_string(),
            dir.path().to_string_lossy().into_owned(),
        );
        assert!(CsvSink::new(bad_props, Arc::clone(&registry)).is_err());

        // Valid configuration writes Dropwizard-formatted CSV files.
        let mut props = Properties::new();
        props.insert("period".to_string(), "1".to_string());
        props.insert("unit".to_string(), "SECONDS".to_string());
        props.insert(
            "directory".to_string(),
            dir.path().to_string_lossy().into_owned(),
        );

        let counter = registry.counter("worker.ActiveConnections");
        counter.inc_by(7);
        registry.gauge(
            "worker.ActiveSlots",
            Arc::new(crate::metrics::core::FnGauge::new(|| 3i64)),
        );
        let hist = registry.histogram("worker.FileSizes", 16);
        hist.update(100);
        hist.update(300);
        let meter = registry.meter_with(
            "worker.BytesRate",
            Arc::new(crate::metrics::core::Meter::new()),
        );
        meter.mark_n(10);
        let timer = registry.timer("worker.CommitLatency", 16);
        timer.update(Duration::from_millis(5));
        timer.update(Duration::from_millis(15));

        let sink = CsvSink::new(props, Arc::clone(&registry)).unwrap();
        assert_eq!(sink.poll_period(), 1);
        assert_eq!(sink.poll_unit(), TimeUnit::Seconds);
        assert_eq!(sink.poll_dir(), dir.path());

        // Report twice to verify header is written once and rows are appended.
        sink.report();
        counter.inc_by(3);
        sink.report();

        let counter_csv =
            fs::read_to_string(dir.path().join("worker.ActiveConnections.csv")).unwrap();
        let counter_lines: Vec<&str> = counter_csv.lines().collect();
        assert_eq!(counter_lines.len(), 3);
        assert_eq!(counter_lines[0], "t,count");
        assert!(counter_lines[1].ends_with(",7"));
        assert!(counter_lines[2].ends_with(",10"));

        let gauge_csv = fs::read_to_string(dir.path().join("worker.ActiveSlots.csv")).unwrap();
        assert!(gauge_csv.starts_with("t,value\n"));
        assert!(gauge_csv.lines().nth(1).unwrap().ends_with(",3"));

        let hist_csv = fs::read_to_string(dir.path().join("worker.FileSizes.csv")).unwrap();
        assert!(hist_csv.starts_with("t,count,max,mean,min,stddev,p50,p75,p95,p98,p99,p999\n"));

        let meter_csv = fs::read_to_string(dir.path().join("worker.BytesRate.csv")).unwrap();
        assert!(meter_csv.starts_with("t,count,mean_rate,m1_rate,m5_rate,m15_rate,rate_unit\n"));
        assert!(meter_csv.contains(",events/second"));

        let timer_csv = fs::read_to_string(dir.path().join("worker.CommitLatency.csv")).unwrap();
        assert!(timer_csv.starts_with(
            "t,count,max,mean,min,stddev,p50,p75,p95,p98,p99,p999,mean_rate,m1_rate,m5_rate,m15_rate,rate_unit,duration_unit\n"
        ));
        assert!(timer_csv.contains(",calls/second,milliseconds"));
    }

    #[tokio::test]
    async fn logger_sink_periodically_scrapes_and_drains_timer_queues() {
        let conf = test_conf();
        conf.set("celeborn.metrics.timer.slidingWindow.size", "1")
            .unwrap();
        conf.set("celeborn.metrics.loggerSink.scrape.interval", "20ms")
            .unwrap();
        conf.set("celeborn.metrics.loggerSink.output.enabled", "true")
            .unwrap();

        let src = Arc::new(AbstractSource::new(&conf, Role::WORKER, "worker"));
        src.add_timer("PushDataTime");
        src.start_timer("PushDataTime", "k1");
        src.stop_timer("PushDataTime", "k1");
        assert_eq!(src.get_all_metrics_num(), 2); // 1 queued timer snapshot + 1 named timer

        let sink = LoggerSink::new(vec![src.clone() as Arc<dyn Source>], &conf);
        assert!(sink.scrape_output_enabled());
        assert_eq!(sink.scrape_interval_ms(), 20);

        sink.start();
        let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
        while src.get_all_metrics_num() > 1 && tokio::time::Instant::now() < deadline {
            tokio::time::sleep(Duration::from_millis(15)).await;
        }
        sink.stop();

        // Timer queue must have been drained by the periodic scrape.
        assert!(src.get_and_clear_timer_metrics().is_empty());
        assert!(src
            .get_timer("PushDataTime", &Labels::new())
            .unwrap()
            .timer
            .snapshot()
            .is_empty());
    }

    #[test]
    fn logger_sink_thread_fallback_and_scrape_once() {
        let conf = test_conf();
        conf.set("celeborn.metrics.timer.slidingWindow.size", "1")
            .unwrap();
        conf.set("celeborn.metrics.loggerSink.scrape.interval", "20ms")
            .unwrap();

        let src = Arc::new(AbstractSource::new(&conf, Role::WORKER, "worker"));
        src.add_timer("FetchChunkTime");
        src.start_timer("FetchChunkTime", "k1");
        src.stop_timer("FetchChunkTime", "k1");

        let sink = LoggerSink::new(vec![src.clone() as Arc<dyn Source>], &conf);
        sink.scrape_once();
        assert!(src.get_and_clear_timer_metrics().is_empty());

        // Start/stop outside Tokio runtime uses std::thread fallback cleanly.
        src.start_timer("FetchChunkTime", "k2");
        src.stop_timer("FetchChunkTime", "k2");
        sink.start();
        let deadline = std::time::Instant::now() + Duration::from_secs(3);
        while src.get_all_metrics_num() > 1 && std::time::Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(15));
        }
        sink.stop();
        assert!(src.get_and_clear_timer_metrics().is_empty());
    }

    #[tokio::test]
    async fn metrics_system_registers_wildcards_sinks_servlets_and_lifecycle() {
        let dir = TempDir::new().unwrap();
        let conf = test_conf();
        conf.set(
            "celeborn.metrics.conf.*.sink.prometheusServlet.class",
            PROMETHEUS_SERVLET_CLASS,
        )
        .unwrap();
        conf.set(
            "celeborn.metrics.conf.*.sink.jsonServlet.class",
            JSON_SERVLET_CLASS,
        )
        .unwrap();
        conf.set(
            "celeborn.metrics.conf.*.sink.loggerSink.class",
            LOGGER_SINK_CLASS,
        )
        .unwrap();
        conf.set(
            "celeborn.metrics.conf.worker.sink.csv.class",
            CSV_SINK_CLASS,
        )
        .unwrap();
        conf.set("celeborn.metrics.conf.worker.sink.csv.period", "1")
            .unwrap();
        conf.set("celeborn.metrics.conf.worker.sink.csv.unit", "SECONDS")
            .unwrap();
        conf.set(
            "celeborn.metrics.conf.worker.sink.csv.directory",
            dir.path().to_string_lossy().as_ref(),
        )
        .unwrap();
        conf.set("celeborn.metrics.prometheus.path", "/custom/prometheus")
            .unwrap();
        conf.set("celeborn.metrics.json.path", "/custom/json")
            .unwrap();
        conf.set("celeborn.metrics.json.pretty.enabled", "false")
            .unwrap();

        let ms = MetricsSystem::create_metrics_system("worker", conf.clone());
        assert!(!ms.running());
        // Cannot fetch servlet handlers before start().
        assert!(ms.get_servlet_handlers().is_err());

        let worker_src = populated_source(&conf, "worker");
        ms.register_source(worker_src.clone() as Arc<dyn Source>);
        assert_eq!(ms.get_sources_by_name("worker").len(), 1);

        ms.start().unwrap();
        assert!(ms.running());
        // Starting twice returns an error.
        assert!(ms.start().is_err());

        // LoggerSink + CsvSink = 2 active sinks in `sinks`.
        assert_eq!(ms.sinks().len(), 2);

        // Registering a source after start() is visible to live servlets.
        let rpc_src = Arc::new(AbstractSource::new(&conf, Role::WORKER, "rpc"));
        rpc_src.add_counter("RpcRequestCount");
        rpc_src.inc_counter("RpcRequestCount", 9);
        ms.register_source(rpc_src.clone() as Arc<dyn Source>);

        let handlers = ms.get_servlet_handlers().unwrap();
        assert_eq!(handlers.len(), 2);
        assert_eq!(handlers[0].path(), "/custom/prometheus");
        assert_eq!(handlers[0].content_type(), "text/plain");
        assert_eq!(handlers[1].path(), "/custom/json");
        assert_eq!(handlers[1].content_type(), "text/json");

        let prom_text = handlers[0].handle();
        assert!(prom_text.contains("metrics_ActiveConnectionCount_Count"));
        assert!(prom_text.contains("metrics_RpcRequestCount_Count"));

        let json_text = handlers[1].handle();
        let entries: Vec<MetricData> = serde_json::from_str(&json_text).unwrap();
        assert!(entries.iter().any(|m| m.name == "RpcRequestCount"));

        // Manual report flushes CsvSink immediately.
        ms.report();
        let csv_entries: Vec<_> = fs::read_dir(dir.path()).unwrap().collect();
        assert!(!csv_entries.is_empty());

        // Removing a source removes it from both sources and root registry.
        let rpc_arc: Arc<dyn Source> = rpc_src;
        ms.remove_source(&rpc_arc);
        assert!(ms.get_sources_by_name("rpc").is_empty());
        assert!(!ms
            .registry()
            .counters()
            .keys()
            .any(|k| k.starts_with("rpc.")));

        ms.stop();
        assert!(!ms.running());
        // Calling stop() again is safe (warns and remains stopped).
        ms.stop();
    }

    #[test]
    fn metrics_system_rejects_unknown_sink_class_and_supports_custom_factories() {
        let bad_conf = test_conf();
        bad_conf
            .set(
                "celeborn.metrics.conf.*.sink.bogus.class",
                "org.example.NonExistentSink",
            )
            .unwrap();
        let bad_ms = MetricsSystem::new("worker", bad_conf);
        assert!(bad_ms.start().is_err());
        assert!(!bad_ms.running());

        // Custom sink & static source factories.
        let custom_conf = test_conf();
        custom_conf
            .set(
                "celeborn.metrics.conf.worker.sink.custom.class",
                "org.example.CountingSink",
            )
            .unwrap();
        custom_conf
            .set(
                "celeborn.metrics.conf.worker.org.apache.celeborn.common.metrics.source.custom.class",
                "org.example.StaticSource",
            )
            .unwrap();

        struct CountingSink {
            starts: Arc<AtomicUsize>,
            reports: Arc<AtomicUsize>,
            stops: Arc<AtomicUsize>,
        }
        impl Sink for CountingSink {
            fn start(&self) {
                self.starts.fetch_add(1, Ordering::Relaxed);
            }
            fn stop(&self) {
                self.stops.fetch_add(1, Ordering::Relaxed);
            }
            fn report(&self) {
                self.reports.fetch_add(1, Ordering::Relaxed);
            }
        }

        let starts = Arc::new(AtomicUsize::new(0));
        let reports = Arc::new(AtomicUsize::new(0));
        let stops = Arc::new(AtomicUsize::new(0));

        let ms = MetricsSystem::new("worker", custom_conf.clone());
        let s_starts = Arc::clone(&starts);
        let s_reports = Arc::clone(&reports);
        let s_stops = Arc::clone(&stops);
        ms.register_sink_factory(
            "org.example.CountingSink",
            Arc::new(move |_props, _reg| {
                Ok(Arc::new(CountingSink {
                    starts: Arc::clone(&s_starts),
                    reports: Arc::clone(&s_reports),
                    stops: Arc::clone(&s_stops),
                }))
            }),
        );
        let src_conf = custom_conf.clone();
        ms.register_source_factory(
            "org.example.StaticSource",
            Arc::new(move |_props| {
                let s = Arc::new(AbstractSource::new(&src_conf, Role::WORKER, "static"));
                s.add_counter("StaticCounter");
                s.inc_counter("StaticCounter", 1);
                Ok(s as Arc<dyn Source>)
            }),
        );

        ms.start().unwrap();
        assert_eq!(starts.load(Ordering::Relaxed), 1);
        assert_eq!(ms.get_sources_by_name("static").len(), 1);
        ms.report();
        assert_eq!(reports.load(Ordering::Relaxed), 1);
        ms.stop();
        assert_eq!(stops.load(Ordering::Relaxed), 1);
    }

    #[test]
    fn metrics_system_check_minimal_polling_period() {
        assert!(MetricsSystem::check_minimal_polling_period(TimeUnit::Seconds, 1).is_ok());
        assert!(MetricsSystem::check_minimal_polling_period(TimeUnit::Milliseconds, 999).is_err());
    }

    #[test]
    fn csv_filename_sanitization_and_direct_metrics_rendering() {
        assert_eq!(sanitize_csv_filename("a/b\\c"), "a_b_c");
        assert_eq!(sanitize_csv_filename(".."), "_metric");
        assert_eq!(sanitize_csv_filename("foo..bar"), "foo__bar");
        assert_eq!(sanitize_csv_filename(""), "_metric");

        // MetricsSystem direct rendering helpers work even when no servlets are configured.
        let conf = test_conf();
        let ms = MetricsSystem::new("worker", conf.clone());
        let src = populated_source(&conf, "worker");
        ms.register_source(src as Arc<dyn Source>);
        ms.start_with_options(false).unwrap();
        assert!(ms.get_servlet_handlers().unwrap().is_empty());

        let prom = ms.get_prometheus_metrics();
        assert!(prom.contains("metrics_ActiveConnectionCount_Count"));
        let json = ms.get_json_metrics();
        let parsed: Vec<MetricData> = serde_json::from_str(&json).unwrap();
        assert!(parsed.iter().any(|m| m.name == "ActiveSlotsCount"));
        ms.stop();
    }
}
