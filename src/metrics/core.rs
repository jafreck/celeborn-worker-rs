//! Core metrics primitives, configuration, registry, and [`AbstractSource`].
//!
//! Mirrors Apache Celeborn 0.7.0 `org.apache.celeborn.common.metrics`:
//! - [`MetricLabels`] and deterministic Prometheus label formatting (`{k1="v1",k2="v2"}`)
//! - [`MetricsConfig`] (loading `metrics.properties` and `celeborn.metrics.conf.*` wildcards)
//! - [`MetricsUtils`] (minimal polling period validation and `TimeUnit` parsing)
//! - [`ResettableSlidingWindowReservoir`] and [`Snapshot`] (Dropwizard `UniformSnapshot` parity)
//! - [`Counter`], [`Gauge`], [`Meter`], [`CelebornHistogram`], [`CelebornTimer`], and [`MetricRegistry`]
//! - [`Role`], [`Source`], and [`AbstractSource`] (counters, gauges, meters, histograms, timers,
//!   labeled metrics, sampling, stale timer cleanup, and Prometheus text exposition)

use std::borrow::Cow;
use std::collections::{BTreeMap, HashMap, VecDeque};
use std::fmt;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use crate::common::conf::{entries, load_properties_from_file, CelebornConf};
use crate::common::config_entry::TimeUnit;
use crate::common::{CelebornError, Result};
use dashmap::DashMap;
use parking_lot::{Mutex, RwLock};
use regex::Regex;
use serde::{Serialize, Serializer};
use std::sync::LazyLock;
use tracing::{error, warn};

/// Ordered map of metric label key-value pairs.
pub type Labels = BTreeMap<String, String>;

/// Ordered map of string key-value properties (mirrors `java.util.Properties`).
pub type Properties = BTreeMap<String, String>;

static INSTANCE_REGEX: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"^(\*|[a-zA-Z]+)\.(.+)$").expect("valid instance regex"));

static NON_ALNUM_REGEX: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"[^a-zA-Z0-9]").expect("valid normalize regex"));

const DEFAULT_MASTER_HTTP_PORT: i32 = 9098;
const DEFAULT_WORKER_HTTP_PORT: i32 = 9096;
const STALE_TIMER_MAP_THRESHOLD: usize = 5_000;
const STALE_TIMER_AGE: Duration = Duration::from_secs(15 * 60);
const CLEANER_INTERVAL: Duration = Duration::from_secs(10 * 60);
const MIN_TIMER_QUEUE_CAP: usize = 4_096;

// ============================================================================
// Role
// ============================================================================

/// Standard Celeborn role constants used in the `role` metric label,
/// matching `org.apache.celeborn.common.metrics.source.Role`.
pub struct Role;

impl Role {
    pub const MASTER: &'static str = "Master";
    pub const WORKER: &'static str = "Worker";
    pub const CLIENT: &'static str = "Client";
}

// ============================================================================
// MetricLabels
// ============================================================================

/// Trait implemented by named metrics carrying Prometheus-style key-value labels,
/// matching `org.apache.celeborn.common.metrics.MetricLabels`.
pub trait MetricLabels {
    /// Returns the metric's label map.
    fn labels(&self) -> &Labels;

    /// Returns the canonical sorted `{k="v",...}` representation of the metric's labels.
    fn label_string(&self) -> &str;
}

/// Formats a label map into the exact Celeborn Prometheus label string `{k1="v1",k2="v2"}`.
///
/// Entries are formatted as `k="v"`, sorted lexicographically, and joined with `,` inside `{}`.
/// Matches `MetricLabels.labelString`.
pub fn format_label_string<K, V, I>(labels: I) -> String
where
    K: AsRef<str>,
    V: AsRef<str>,
    I: IntoIterator<Item = (K, V)>,
{
    let mut parts: Vec<String> = labels
        .into_iter()
        .map(|(k, v)| format!("{}=\"{}\"", k.as_ref(), v.as_ref()))
        .collect();
    parts.sort();
    format!("{{{}}}", parts.join(","))
}

// ============================================================================
// MetricsUtils
// ============================================================================

/// Utility helpers for metrics configuration and polling intervals,
/// matching `org.apache.celeborn.common.metrics.MetricsUtils`.
pub struct MetricsUtils;

impl MetricsUtils {
    pub const MINIMAL_POLL_UNIT: TimeUnit = TimeUnit::Seconds;
    pub const MINIMAL_POLL_PERIOD: i64 = 1;

    /// Validates that `(poll_period, poll_unit)` is at least 1 second,
    /// matching `MetricsUtils.checkMinimalPollingPeriod`.
    pub fn check_minimal_polling_period(poll_unit: TimeUnit, poll_period: i32) -> Result<()> {
        let period = Self::MINIMAL_POLL_UNIT.convert(i64::from(poll_period), poll_unit);
        if period < Self::MINIMAL_POLL_PERIOD {
            return Err(CelebornError::InvalidConfig(format!(
                "Polling period {poll_period} {} below than minimal polling period ",
                time_unit_java_name(poll_unit)
            )));
        }
        Ok(())
    }

    /// Parses Java `java.util.concurrent.TimeUnit` enum names case-insensitively.
    pub fn parse_time_unit(unit: &str) -> Result<TimeUnit> {
        match unit.trim().to_ascii_uppercase().as_str() {
            "NANOSECONDS" => Ok(TimeUnit::Nanoseconds),
            "MICROSECONDS" => Ok(TimeUnit::Microseconds),
            "MILLISECONDS" => Ok(TimeUnit::Milliseconds),
            "SECONDS" => Ok(TimeUnit::Seconds),
            "MINUTES" => Ok(TimeUnit::Minutes),
            "HOURS" => Ok(TimeUnit::Hours),
            "DAYS" => Ok(TimeUnit::Days),
            other => Err(CelebornError::InvalidConfig(format!(
                "Unknown TimeUnit '{other}'"
            ))),
        }
    }
}

fn time_unit_java_name(unit: TimeUnit) -> &'static str {
    match unit {
        TimeUnit::Nanoseconds => "NANOSECONDS",
        TimeUnit::Microseconds => "MICROSECONDS",
        TimeUnit::Milliseconds => "MILLISECONDS",
        TimeUnit::Seconds => "SECONDS",
        TimeUnit::Minutes => "MINUTES",
        TimeUnit::Hours => "HOURS",
        TimeUnit::Days => "DAYS",
    }
}

// ============================================================================
// MetricsConfig
// ============================================================================

/// Loads and partitions metrics properties from `metrics.properties` and
/// `celeborn.metrics.conf.*` configuration keys, matching `MetricsConfig.scala`.
#[derive(Debug, Clone)]
pub struct MetricsConfig {
    conf: CelebornConf,
    properties: Properties,
    per_instance_sub_properties: HashMap<String, Properties>,
}

impl MetricsConfig {
    pub const DEFAULT_PREFIX: &'static str = "*";
    pub const DEFAULT_METRICS_CONF_FILENAME: &'static str = "metrics.properties";

    /// Creates a new uninitialized [`MetricsConfig`] bound to `conf`.
    /// Call [`MetricsConfig::initialize`] before calling [`MetricsConfig::get_instance`].
    pub fn new(conf: CelebornConf) -> Self {
        Self {
            conf,
            properties: Properties::new(),
            per_instance_sub_properties: HashMap::new(),
        }
    }

    /// Creates and immediately initializes a [`MetricsConfig`].
    pub fn initialized(conf: CelebornConf) -> Self {
        let mut cfg = Self::new(conf);
        cfg.initialize();
        cfg
    }

    fn set_default_properties(&mut self) {
        // Matches Scala's no-op setDefaultProperties hook.
    }

    /// Loads properties from `celeborn.metrics.conf` (or default `metrics.properties`),
    /// overlays `celeborn.metrics.conf.*` keys from `CelebornConf`, groups them by instance,
    /// and merges wildcard `*` defaults into each specific instance without overwriting.
    pub fn initialize(&mut self) {
        self.properties.clear();
        self.per_instance_sub_properties.clear();

        self.set_default_properties();

        let metrics_conf_path = self.conf.metrics_conf().ok().flatten();
        self.load_properties_from_file(metrics_conf_path.as_deref());

        let prefix = format!("{}.", entries::METRICS_CONF.key());
        for (k, v) in self.conf.get_all() {
            if let Some(stripped) = k.strip_prefix(&prefix) {
                self.properties.insert(stripped.to_string(), v);
            }
        }

        let mut per_instance = Self::sub_properties(&self.properties, &INSTANCE_REGEX);
        if let Some(default_sub) = per_instance.get(Self::DEFAULT_PREFIX).cloned() {
            for (instance, props) in &mut per_instance {
                if instance != Self::DEFAULT_PREFIX {
                    for (k, v) in &default_sub {
                        props.entry(k.clone()).or_insert_with(|| v.clone());
                    }
                }
            }
        }
        self.per_instance_sub_properties = per_instance;
    }

    /// Splits `prop` into sub-property maps keyed by capture group 1 of `regex`,
    /// with inner keys set to capture group 2, matching `MetricsConfig.subProperties`.
    pub fn sub_properties(prop: &Properties, regex: &Regex) -> HashMap<String, Properties> {
        let mut sub_props: HashMap<String, Properties> = HashMap::new();
        for (k, v) in prop {
            if let Some(caps) = regex.captures(k) {
                let full_match = caps.get(0);
                if full_match.is_some_and(|m| m.start() == 0 && m.end() == k.len()) {
                    if let (Some(prefix), Some(suffix)) = (caps.get(1), caps.get(2)) {
                        sub_props
                            .entry(prefix.as_str().to_string())
                            .or_default()
                            .insert(suffix.as_str().to_string(), v.clone());
                    }
                }
            }
        }
        sub_props
    }

    /// Returns the merged properties for `inst`, falling back to `*` defaults or an empty map.
    pub fn get_instance(&self, inst: &str) -> Properties {
        if let Some(props) = self.per_instance_sub_properties.get(inst) {
            props.clone()
        } else {
            self.per_instance_sub_properties
                .get(Self::DEFAULT_PREFIX)
                .cloned()
                .unwrap_or_default()
        }
    }

    /// Returns the raw merged properties table loaded by [`MetricsConfig::initialize`].
    pub fn properties(&self) -> &Properties {
        &self.properties
    }

    /// Returns the per-instance sub-properties map computed by [`MetricsConfig::initialize`].
    pub fn per_instance_sub_properties(&self) -> &HashMap<String, Properties> {
        &self.per_instance_sub_properties
    }

    fn load_properties_from_file(&mut self, path: Option<&str>) {
        let resolved: Option<PathBuf> = match path {
            Some(f) => Some(PathBuf::from(f)),
            None => self.default_metrics_properties_file(),
        };

        let Some(file_path) = resolved else {
            return;
        };

        match load_properties_from_file(&file_path) {
            Ok(pairs) => {
                for (k, v) in pairs {
                    self.properties.insert(k, v);
                }
            }
            Err(err) => {
                let file_name = path.unwrap_or(Self::DEFAULT_METRICS_CONF_FILENAME);
                error!("Error loading configuration file {file_name}: {err}");
            }
        }
    }

    fn default_metrics_properties_file(&self) -> Option<PathBuf> {
        let conf_dir = self.conf.getenv("CELEBORN_CONF_DIR").or_else(|| {
            self.conf
                .getenv("CELEBORN_HOME")
                .map(|home| Path::new(&home).join("conf").to_string_lossy().into_owned())
        })?;
        let candidate = Path::new(&conf_dir).join(Self::DEFAULT_METRICS_CONF_FILENAME);
        if candidate.is_file() {
            Some(candidate)
        } else {
            None
        }
    }
}

// ============================================================================
// Snapshot & ResettableSlidingWindowReservoir
// ============================================================================

/// Statistical snapshot of sorted `i64` measurements,
/// matching Dropwizard Metrics `UniformSnapshot`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Snapshot {
    values: Vec<i64>,
}

impl Snapshot {
    /// Creates a new [`Snapshot`] from unsorted measurements.
    pub fn new(mut values: Vec<i64>) -> Self {
        values.sort_unstable();
        Self { values }
    }

    /// Returns the number of measurements in the snapshot.
    #[inline]
    pub fn size(&self) -> usize {
        self.values.len()
    }

    /// Returns `true` if there are no measurements.
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.values.is_empty()
    }

    /// Returns the sorted slice of measurements.
    #[inline]
    pub fn values(&self) -> &[i64] {
        &self.values
    }

    /// Returns the minimum measurement, or `0` if empty.
    #[inline]
    pub fn min(&self) -> i64 {
        self.values.first().copied().unwrap_or(0)
    }

    /// Returns the maximum measurement, or `0` if empty.
    #[inline]
    pub fn max(&self) -> i64 {
        self.values.last().copied().unwrap_or(0)
    }

    /// Returns the arithmetic mean of the measurements, or `0.0` if empty.
    pub fn mean(&self) -> f64 {
        if self.values.is_empty() {
            return 0.0;
        }
        let sum: i128 = self.values.iter().map(|&v| i128::from(v)).sum();
        (sum as f64) / (self.values.len() as f64)
    }

    /// Returns the sample standard deviation of the measurements, or `0.0` if `size <= 1`.
    pub fn std_dev(&self) -> f64 {
        if self.values.len() <= 1 {
            return 0.0;
        }
        let mean = self.mean();
        let sum_sq: f64 = self
            .values
            .iter()
            .map(|&v| {
                let diff = (v as f64) - mean;
                diff * diff
            })
            .sum();
        (sum_sq / ((self.values.len() - 1) as f64)).sqrt()
    }

    /// Computes the interpolated quantile in `[0.0, 1.0]`, matching Dropwizard
    /// `UniformSnapshot.getValue(quantile)`.
    pub fn value(&self, quantile: f64) -> f64 {
        if quantile.is_nan() || !(0.0..=1.0).contains(&quantile) {
            return 0.0;
        }
        if self.values.is_empty() {
            return 0.0;
        }
        let pos = quantile * ((self.values.len() + 1) as f64);
        let index = pos.floor() as usize;
        if index < 1 {
            return self.values[0] as f64;
        }
        if index >= self.values.len() {
            return self.values[self.values.len() - 1] as f64;
        }
        let lower = self.values[index - 1] as f64;
        let upper = self.values[index] as f64;
        lower + (pos - pos.floor()) * (upper - lower)
    }

    /// 50th percentile (median).
    #[inline]
    pub fn median(&self) -> f64 {
        self.value(0.5)
    }

    /// 75th percentile.
    #[inline]
    pub fn p75(&self) -> f64 {
        self.value(0.75)
    }

    /// 95th percentile.
    #[inline]
    pub fn p95(&self) -> f64 {
        self.value(0.95)
    }

    /// 98th percentile.
    #[inline]
    pub fn p98(&self) -> f64 {
        self.value(0.98)
    }

    /// 99th percentile.
    #[inline]
    pub fn p99(&self) -> f64 {
        self.value(0.99)
    }

    /// 99.9th percentile.
    #[inline]
    pub fn p999(&self) -> f64 {
        self.value(0.999)
    }
}

#[derive(Debug)]
struct ReservoirInner {
    measurements: Vec<i64>,
    index: usize,
    full: bool,
}

/// Fixed-capacity ring-buffer reservoir that can be reset after each metrics scrape,
/// matching `ResettableSlidingWindowReservoir.scala`.
#[derive(Debug)]
pub struct ResettableSlidingWindowReservoir {
    capacity: usize,
    inner: Mutex<ReservoirInner>,
}

impl ResettableSlidingWindowReservoir {
    /// Creates a reservoir storing at most `size` recent measurements.
    pub fn new(size: usize) -> Self {
        Self {
            capacity: size,
            inner: Mutex::new(ReservoirInner {
                measurements: vec![0; size],
                index: 0,
                full: false,
            }),
        }
    }

    /// Returns the configured window capacity.
    #[inline]
    pub fn capacity(&self) -> usize {
        self.capacity
    }

    /// Returns the number of currently populated measurements (`<= capacity`).
    pub fn size(&self) -> usize {
        let guard = self.inner.lock();
        if !guard.full {
            guard.index.min(self.capacity)
        } else {
            self.capacity
        }
    }

    /// Records a new measurement, overwriting the oldest slot once full.
    pub fn update(&self, value: i64) {
        if self.capacity == 0 {
            return;
        }
        let mut guard = self.inner.lock();
        let idx = guard.index;
        guard.measurements[idx] = value;
        guard.index += 1;
        if guard.index >= self.capacity {
            guard.index = 0;
            if !guard.full {
                guard.full = true;
            }
        }
    }

    /// Returns a [`Snapshot`] of the currently recorded measurements.
    pub fn snapshot(&self) -> Snapshot {
        let values = {
            let guard = self.inner.lock();
            let len = if !guard.full {
                guard.index.min(self.capacity)
            } else {
                self.capacity
            };
            guard.measurements[..len].to_vec()
        };
        Snapshot::new(values)
    }

    /// Clears all stored measurements and resets the write cursor to 0.
    pub fn reset(&self) {
        let mut guard = self.inner.lock();
        guard.measurements.fill(0);
        guard.full = false;
        guard.index = 0;
    }
}

// ============================================================================
// Counter, Gauge, Meter, CelebornHistogram, CelebornTimer
// ============================================================================

/// Atomic signed 64-bit counter matching Dropwizard `Counter`.
#[derive(Debug, Default)]
pub struct Counter {
    count: AtomicI64,
}

impl Counter {
    pub fn new() -> Self {
        Self::default()
    }

    #[inline]
    pub fn inc(&self) {
        self.count.fetch_add(1, Ordering::Relaxed);
    }

    #[inline]
    pub fn inc_by(&self, n: i64) {
        self.count.fetch_add(n, Ordering::Relaxed);
    }

    #[inline]
    pub fn dec(&self) {
        self.count.fetch_sub(1, Ordering::Relaxed);
    }

    #[inline]
    pub fn dec_by(&self, n: i64) {
        self.count.fetch_sub(n, Ordering::Relaxed);
    }

    #[inline]
    pub fn count(&self) -> i64 {
        self.count.load(Ordering::Relaxed)
    }
}

/// Numeric value produced by a [`Gauge`].
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum GaugeValue {
    Int(i64),
    UInt(u64),
    Float(f64),
}

impl GaugeValue {
    /// Converts the gauge value to `f64` for numeric calculations.
    #[inline]
    pub fn as_f64(self) -> f64 {
        match self {
            Self::Int(v) => v as f64,
            Self::UInt(v) => v as f64,
            Self::Float(v) => v,
        }
    }
}

impl fmt::Display for GaugeValue {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Int(v) => write!(f, "{v}"),
            Self::UInt(v) => write!(f, "{v}"),
            Self::Float(v) => write!(f, "{v}"),
        }
    }
}

impl Serialize for GaugeValue {
    fn serialize<S: Serializer>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error> {
        match self {
            Self::Int(v) => serializer.serialize_i64(*v),
            Self::UInt(v) => serializer.serialize_u64(*v),
            Self::Float(v) => serializer.serialize_f64(*v),
        }
    }
}

impl From<i32> for GaugeValue {
    #[inline]
    fn from(v: i32) -> Self {
        Self::Int(i64::from(v))
    }
}

impl From<i64> for GaugeValue {
    #[inline]
    fn from(v: i64) -> Self {
        Self::Int(v)
    }
}

impl From<isize> for GaugeValue {
    #[inline]
    fn from(v: isize) -> Self {
        Self::Int(v as i64)
    }
}

impl From<u32> for GaugeValue {
    #[inline]
    fn from(v: u32) -> Self {
        Self::UInt(u64::from(v))
    }
}

impl From<u64> for GaugeValue {
    #[inline]
    fn from(v: u64) -> Self {
        Self::UInt(v)
    }
}

impl From<usize> for GaugeValue {
    #[inline]
    fn from(v: usize) -> Self {
        Self::UInt(v as u64)
    }
}

impl From<f32> for GaugeValue {
    #[inline]
    fn from(v: f32) -> Self {
        Self::Float(f64::from(v))
    }
}

impl From<f64> for GaugeValue {
    #[inline]
    fn from(v: f64) -> Self {
        Self::Float(v)
    }
}

/// Instantaneous numeric metric provider, matching Dropwizard `Gauge<T extends Number>`.
pub trait Gauge: Send + Sync {
    fn value(&self) -> GaugeValue;
}

/// Closure-backed [`Gauge`] implementation.
pub struct FnGauge<F> {
    f: F,
}

impl<F, T> FnGauge<F>
where
    F: Fn() -> T + Send + Sync,
    T: Into<GaugeValue>,
{
    pub fn new(f: F) -> Self {
        Self { f }
    }
}

impl<F, T> Gauge for FnGauge<F>
where
    F: Fn() -> T + Send + Sync,
    T: Into<GaugeValue>,
{
    #[inline]
    fn value(&self) -> GaugeValue {
        (self.f)().into()
    }
}

// EWMA implementation matching Dropwizard Metrics `EWMA` (5-second tick interval).
const EWMA_TICK_INTERVAL_SECS: f64 = 5.0;
const EWMA_TICK_INTERVAL_NANOS: u64 = 5_000_000_000;

#[derive(Debug)]
struct Ewma {
    alpha: f64,
    interval_secs: f64,
    initialized: bool,
    rate: f64,
    uncounted: i64,
}

impl Ewma {
    fn new(minutes: f64) -> Self {
        let alpha = 1.0 - (-EWMA_TICK_INTERVAL_SECS / 60.0 / minutes).exp();
        Self {
            alpha,
            interval_secs: EWMA_TICK_INTERVAL_SECS,
            initialized: false,
            rate: 0.0,
            uncounted: 0,
        }
    }

    fn update(&mut self, n: i64) {
        self.uncounted = self.uncounted.saturating_add(n);
    }

    fn tick(&mut self) {
        let count = self.uncounted as f64;
        self.uncounted = 0;
        let instant_rate = count / self.interval_secs;
        if self.initialized {
            self.rate += self.alpha * (instant_rate - self.rate);
        } else {
            self.rate = instant_rate;
            self.initialized = true;
        }
    }

    fn rate_per_second(&self) -> f64 {
        self.rate
    }
}

#[derive(Debug)]
struct MeterRates {
    m1: Ewma,
    m5: Ewma,
    m15: Ewma,
}

/// Rate-tracking meter matching Dropwizard `Meter` (mean, 1m, 5m, 15m EWMA rates).
/// Also supports a custom count supplier matching `AbstractSource.MeterSupplier`.
pub struct Meter {
    count: AtomicI64,
    count_supplier: Option<Box<dyn Fn() -> i64 + Send + Sync>>,
    start_time: Instant,
    last_tick_nanos: AtomicU64,
    rates: Mutex<MeterRates>,
}

impl fmt::Debug for Meter {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Meter")
            .field("count", &self.count())
            .field("has_supplier", &self.count_supplier.is_some())
            .finish()
    }
}

impl Default for Meter {
    fn default() -> Self {
        Self::new()
    }
}

impl Meter {
    pub fn new() -> Self {
        Self {
            count: AtomicI64::new(0),
            count_supplier: None,
            start_time: Instant::now(),
            last_tick_nanos: AtomicU64::new(0),
            rates: Mutex::new(MeterRates {
                m1: Ewma::new(1.0),
                m5: Ewma::new(5.0),
                m15: Ewma::new(15.0),
            }),
        }
    }

    /// Creates a [`Meter`] whose `count()` delegates to `f`, matching `MeterSupplier`.
    pub fn with_count_supplier<F>(f: F) -> Self
    where
        F: Fn() -> i64 + Send + Sync + 'static,
    {
        let mut meter = Self::new();
        meter.count_supplier = Some(Box::new(f));
        meter
    }

    pub fn mark(&self) {
        self.mark_n(1);
    }

    pub fn mark_n(&self, n: i64) {
        self.tick_if_necessary();
        self.count.fetch_add(n, Ordering::Relaxed);
        let mut rates = self.rates.lock();
        rates.m1.update(n);
        rates.m5.update(n);
        rates.m15.update(n);
    }

    pub fn count(&self) -> i64 {
        if let Some(ref supplier) = self.count_supplier {
            supplier()
        } else {
            self.count.load(Ordering::Relaxed)
        }
    }

    pub fn mean_rate(&self) -> f64 {
        let count = self.count();
        if count == 0 {
            return 0.0;
        }
        let elapsed = self.start_time.elapsed().as_secs_f64();
        if elapsed <= 0.0 {
            0.0
        } else {
            (count as f64) / elapsed
        }
    }

    pub fn one_minute_rate(&self) -> f64 {
        self.tick_if_necessary();
        self.rates.lock().m1.rate_per_second()
    }

    pub fn five_minute_rate(&self) -> f64 {
        self.tick_if_necessary();
        self.rates.lock().m5.rate_per_second()
    }

    pub fn fifteen_minute_rate(&self) -> f64 {
        self.tick_if_necessary();
        self.rates.lock().m15.rate_per_second()
    }

    fn tick_if_necessary(&self) {
        let old_tick = self.last_tick_nanos.load(Ordering::Relaxed);
        let new_tick = self
            .start_time
            .elapsed()
            .as_nanos()
            .min(u128::from(u64::MAX)) as u64;
        let age = new_tick.saturating_sub(old_tick);
        if age >= EWMA_TICK_INTERVAL_NANOS {
            let new_interval_start = new_tick - (age % EWMA_TICK_INTERVAL_NANOS);
            if self
                .last_tick_nanos
                .compare_exchange(
                    old_tick,
                    new_interval_start,
                    Ordering::AcqRel,
                    Ordering::Relaxed,
                )
                .is_ok()
            {
                let required_ticks = (age / EWMA_TICK_INTERVAL_NANOS).min(1_000);
                let mut rates = self.rates.lock();
                for _ in 0..required_ticks {
                    rates.m1.tick();
                    rates.m5.tick();
                    rates.m15.tick();
                }
            }
        }
    }
}

/// Histogram backed by a [`ResettableSlidingWindowReservoir`],
/// matching `CelebornHistogram.scala`.
#[derive(Debug)]
pub struct CelebornHistogram {
    count: AtomicI64,
    reservoir: ResettableSlidingWindowReservoir,
}

impl CelebornHistogram {
    pub fn new(reservoir: ResettableSlidingWindowReservoir) -> Self {
        Self {
            count: AtomicI64::new(0),
            reservoir,
        }
    }

    pub fn with_window_size(window_size: usize) -> Self {
        Self::new(ResettableSlidingWindowReservoir::new(window_size))
    }

    pub fn update(&self, value: i64) {
        self.count.fetch_add(1, Ordering::Relaxed);
        self.reservoir.update(value);
    }

    #[inline]
    pub fn count(&self) -> i64 {
        self.count.load(Ordering::Relaxed)
    }

    #[inline]
    pub fn snapshot(&self) -> Snapshot {
        self.reservoir.snapshot()
    }

    #[inline]
    pub fn reservoir(&self) -> &ResettableSlidingWindowReservoir {
        &self.reservoir
    }

    #[inline]
    pub fn reset_reservoir(&self) {
        self.reservoir.reset();
    }
}

/// Timer backed by a [`ResettableSlidingWindowReservoir`] and a [`Meter`],
/// matching `CelebornTimer.scala`.
#[derive(Debug)]
pub struct CelebornTimer {
    histogram: CelebornHistogram,
    meter: Meter,
}

impl CelebornTimer {
    pub fn new(reservoir: ResettableSlidingWindowReservoir) -> Self {
        Self {
            histogram: CelebornHistogram::new(reservoir),
            meter: Meter::new(),
        }
    }

    pub fn with_window_size(window_size: usize) -> Self {
        Self::new(ResettableSlidingWindowReservoir::new(window_size))
    }

    /// Records a duration measurement in nanoseconds.
    pub fn update(&self, duration: Duration) {
        let nanos = duration.as_nanos().min(i64::MAX as u128) as i64;
        self.update_nanos(nanos);
    }

    /// Records a non-negative duration in nanoseconds (negative values are ignored, matching Dropwizard `Timer`).
    pub fn update_nanos(&self, nanos: i64) {
        if nanos >= 0 {
            self.histogram.update(nanos);
            self.meter.mark();
        }
    }

    #[inline]
    pub fn count(&self) -> i64 {
        self.histogram.count()
    }

    #[inline]
    pub fn snapshot(&self) -> Snapshot {
        self.histogram.snapshot()
    }

    #[inline]
    pub fn reservoir(&self) -> &ResettableSlidingWindowReservoir {
        self.histogram.reservoir()
    }

    #[inline]
    pub fn reset_reservoir(&self) {
        self.histogram.reset_reservoir();
    }

    #[inline]
    pub fn mean_rate(&self) -> f64 {
        self.meter.mean_rate()
    }

    #[inline]
    pub fn one_minute_rate(&self) -> f64 {
        self.meter.one_minute_rate()
    }

    #[inline]
    pub fn five_minute_rate(&self) -> f64 {
        self.meter.five_minute_rate()
    }

    #[inline]
    pub fn fifteen_minute_rate(&self) -> f64 {
        self.meter.fifteen_minute_rate()
    }
}

// ============================================================================
// MetricRegistry
// ============================================================================

/// Polymorphic metric entry held by [`MetricRegistry`].
#[derive(Clone)]
pub enum Metric {
    Counter(Arc<Counter>),
    Gauge(Arc<dyn Gauge>),
    Meter(Arc<Meter>),
    Histogram(Arc<CelebornHistogram>),
    Timer(Arc<CelebornTimer>),
}

impl fmt::Debug for Metric {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Counter(c) => f.debug_tuple("Counter").field(c).finish(),
            Self::Gauge(g) => f.debug_tuple("Gauge").field(&g.value()).finish(),
            Self::Meter(m) => f.debug_tuple("Meter").field(m).finish(),
            Self::Histogram(h) => f.debug_tuple("Histogram").field(h).finish(),
            Self::Timer(t) => f.debug_tuple("Timer").field(t).finish(),
        }
    }
}

/// Thread-safe metric registry mirroring Dropwizard `MetricRegistry`.
///
/// Supports direct metrics and nested child registries (used by `MetricsSystem`
/// to expose all registered sources under their `source_name()` prefix).
#[derive(Default)]
pub struct MetricRegistry {
    metrics: DashMap<String, Metric>,
    sub_registries: DashMap<String, Arc<MetricRegistry>>,
}

impl fmt::Debug for MetricRegistry {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("MetricRegistry")
            .field("direct_count", &self.metrics.len())
            .field("sub_registries", &self.sub_registries.len())
            .finish()
    }
}

impl MetricRegistry {
    pub fn new() -> Self {
        Self::default()
    }

    /// Joins non-empty metric name segments with `.`, matching `MetricRegistry.name`.
    pub fn name(base: &str, parts: &[&str]) -> String {
        let mut out = String::from(base);
        for part in parts {
            if !part.is_empty() {
                if !out.is_empty() {
                    out.push('.');
                }
                out.push_str(part);
            }
        }
        out
    }

    /// Registers a metric under `name`, returning an error if `name` is already registered.
    pub fn register(&self, name: impl Into<String>, metric: Metric) -> Result<()> {
        let key = name.into();
        if self.metrics.contains_key(&key) {
            return Err(CelebornError::InvalidConfig(format!(
                "A metric named {key} already exists"
            )));
        }
        self.metrics.insert(key, metric);
        Ok(())
    }

    /// Registers a child [`MetricRegistry`] under `prefix` (e.g. a source's registry).
    pub fn register_registry(
        &self,
        prefix: impl Into<String>,
        registry: Arc<MetricRegistry>,
    ) -> Result<()> {
        let key = prefix.into();
        if self.sub_registries.contains_key(&key) {
            return Err(CelebornError::InvalidConfig(format!(
                "A metric registry named {key} already exists"
            )));
        }
        self.sub_registries.insert(key, registry);
        Ok(())
    }

    /// Gets or creates a [`Counter`] under `name`.
    pub fn counter(&self, name: &str) -> Arc<Counter> {
        if let Some(existing) = self.metrics.get(name) {
            if let Metric::Counter(c) = existing.value() {
                return Arc::clone(c);
            }
        }
        let counter = Arc::new(Counter::new());
        let entry = self
            .metrics
            .entry(name.to_string())
            .or_insert_with(|| Metric::Counter(Arc::clone(&counter)));
        match entry.value() {
            Metric::Counter(c) => Arc::clone(c),
            _ => counter,
        }
    }

    /// Gets or registers a [`Gauge`] under `name`.
    pub fn gauge(&self, name: &str, gauge: Arc<dyn Gauge>) -> Arc<dyn Gauge> {
        let entry = self
            .metrics
            .entry(name.to_string())
            .or_insert_with(|| Metric::Gauge(Arc::clone(&gauge)));
        match entry.value() {
            Metric::Gauge(g) => Arc::clone(g),
            _ => gauge,
        }
    }

    /// Gets or registers a [`Meter`] under `name`.
    pub fn meter_with(&self, name: &str, meter: Arc<Meter>) -> Arc<Meter> {
        let entry = self
            .metrics
            .entry(name.to_string())
            .or_insert_with(|| Metric::Meter(Arc::clone(&meter)));
        match entry.value() {
            Metric::Meter(m) => Arc::clone(m),
            _ => meter,
        }
    }

    /// Gets or creates a [`CelebornHistogram`] under `name`.
    pub fn histogram(&self, name: &str, sliding_window_size: usize) -> Arc<CelebornHistogram> {
        if let Some(existing) = self.metrics.get(name) {
            if let Metric::Histogram(h) = existing.value() {
                return Arc::clone(h);
            }
        }
        let hist = Arc::new(CelebornHistogram::with_window_size(sliding_window_size));
        let entry = self
            .metrics
            .entry(name.to_string())
            .or_insert_with(|| Metric::Histogram(Arc::clone(&hist)));
        match entry.value() {
            Metric::Histogram(h) => Arc::clone(h),
            _ => hist,
        }
    }

    /// Gets or creates a [`CelebornTimer`] under `name`.
    pub fn timer(&self, name: &str, sliding_window_size: usize) -> Arc<CelebornTimer> {
        if let Some(existing) = self.metrics.get(name) {
            if let Metric::Timer(t) = existing.value() {
                return Arc::clone(t);
            }
        }
        let timer = Arc::new(CelebornTimer::with_window_size(sliding_window_size));
        let entry = self
            .metrics
            .entry(name.to_string())
            .or_insert_with(|| Metric::Timer(Arc::clone(&timer)));
        match entry.value() {
            Metric::Timer(t) => Arc::clone(t),
            _ => timer,
        }
    }

    pub fn contains(&self, name: &str) -> bool {
        self.metrics.contains_key(name)
    }

    pub fn remove(&self, name: &str) -> bool {
        let removed_metric = self.metrics.remove(name).is_some();
        let removed_sub = self.sub_registries.remove(name).is_some();
        removed_metric || removed_sub
    }

    pub fn remove_matching<F>(&self, predicate: F)
    where
        F: Fn(&str) -> bool,
    {
        self.metrics.retain(|k, _| !predicate(k));
        self.sub_registries.retain(|k, _| !predicate(k));
    }

    /// Returns a flattened sorted snapshot of all metrics, including any nested sub-registries.
    pub fn snapshot_metrics(&self) -> BTreeMap<String, Metric> {
        let mut out = BTreeMap::new();
        self.collect_into("", &mut out);
        out
    }

    fn collect_into(&self, prefix: &str, out: &mut BTreeMap<String, Metric>) {
        for entry in &self.metrics {
            let full_name = if prefix.is_empty() {
                entry.key().clone()
            } else {
                Self::name(prefix, &[entry.key()])
            };
            out.insert(full_name, entry.value().clone());
        }
        for sub in &self.sub_registries {
            let sub_prefix = if prefix.is_empty() {
                sub.key().clone()
            } else {
                Self::name(prefix, &[sub.key()])
            };
            sub.value().collect_into(&sub_prefix, out);
        }
    }

    pub fn counters(&self) -> BTreeMap<String, Arc<Counter>> {
        self.snapshot_metrics()
            .into_iter()
            .filter_map(|(k, v)| match v {
                Metric::Counter(c) => Some((k, c)),
                _ => None,
            })
            .collect()
    }

    pub fn gauges(&self) -> BTreeMap<String, Arc<dyn Gauge>> {
        self.snapshot_metrics()
            .into_iter()
            .filter_map(|(k, v)| match v {
                Metric::Gauge(g) => Some((k, g)),
                _ => None,
            })
            .collect()
    }

    pub fn meters(&self) -> BTreeMap<String, Arc<Meter>> {
        self.snapshot_metrics()
            .into_iter()
            .filter_map(|(k, v)| match v {
                Metric::Meter(m) => Some((k, m)),
                _ => None,
            })
            .collect()
    }

    pub fn histograms(&self) -> BTreeMap<String, Arc<CelebornHistogram>> {
        self.snapshot_metrics()
            .into_iter()
            .filter_map(|(k, v)| match v {
                Metric::Histogram(h) => Some((k, h)),
                _ => None,
            })
            .collect()
    }

    pub fn timers(&self) -> BTreeMap<String, Arc<CelebornTimer>> {
        self.snapshot_metrics()
            .into_iter()
            .filter_map(|(k, v)| match v {
                Metric::Timer(t) => Some((k, t)),
                _ => None,
            })
            .collect()
    }
}

// ============================================================================
// Named Metric Wrappers
// ============================================================================

#[derive(Debug, Clone)]
pub struct NamedCounter {
    pub name: String,
    pub counter: Arc<Counter>,
    pub labels: Labels,
    label_string: String,
}

impl NamedCounter {
    pub fn new(name: impl Into<String>, counter: Arc<Counter>, labels: Labels) -> Self {
        let label_string = format_label_string(&labels);
        Self {
            name: name.into(),
            counter,
            labels,
            label_string,
        }
    }
}

impl MetricLabels for NamedCounter {
    #[inline]
    fn labels(&self) -> &Labels {
        &self.labels
    }

    #[inline]
    fn label_string(&self) -> &str {
        &self.label_string
    }
}

#[derive(Clone)]
pub struct NamedGauge {
    pub name: String,
    pub gauge: Arc<dyn Gauge>,
    pub labels: Labels,
    label_string: String,
}

impl fmt::Debug for NamedGauge {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("NamedGauge")
            .field("name", &self.name)
            .field("value", &self.gauge.value())
            .field("labels", &self.labels)
            .finish()
    }
}

impl NamedGauge {
    pub fn new(name: impl Into<String>, gauge: Arc<dyn Gauge>, labels: Labels) -> Self {
        let label_string = format_label_string(&labels);
        Self {
            name: name.into(),
            gauge,
            labels,
            label_string,
        }
    }
}

impl MetricLabels for NamedGauge {
    #[inline]
    fn labels(&self) -> &Labels {
        &self.labels
    }

    #[inline]
    fn label_string(&self) -> &str {
        &self.label_string
    }
}

#[derive(Debug, Clone)]
pub struct NamedMeter {
    pub name: String,
    pub meter: Arc<Meter>,
    pub labels: Labels,
    label_string: String,
}

impl NamedMeter {
    pub fn new(name: impl Into<String>, meter: Arc<Meter>, labels: Labels) -> Self {
        let label_string = format_label_string(&labels);
        Self {
            name: name.into(),
            meter,
            labels,
            label_string,
        }
    }
}

impl MetricLabels for NamedMeter {
    #[inline]
    fn labels(&self) -> &Labels {
        &self.labels
    }

    #[inline]
    fn label_string(&self) -> &str {
        &self.label_string
    }
}

#[derive(Debug, Clone)]
pub struct NamedHistogram {
    pub name: String,
    pub histogram: Arc<CelebornHistogram>,
    pub labels: Labels,
    label_string: String,
}

impl NamedHistogram {
    pub fn new(name: impl Into<String>, histogram: Arc<CelebornHistogram>, labels: Labels) -> Self {
        let label_string = format_label_string(&labels);
        Self {
            name: name.into(),
            histogram,
            labels,
            label_string,
        }
    }
}

impl MetricLabels for NamedHistogram {
    #[inline]
    fn labels(&self) -> &Labels {
        &self.labels
    }

    #[inline]
    fn label_string(&self) -> &str {
        &self.label_string
    }
}

#[derive(Debug, Clone)]
pub struct NamedTimer {
    pub name: String,
    pub timer: Arc<CelebornTimer>,
    pub labels: Labels,
    label_string: String,
}

impl NamedTimer {
    pub fn new(name: impl Into<String>, timer: Arc<CelebornTimer>, labels: Labels) -> Self {
        let label_string = format_label_string(&labels);
        Self {
            name: name.into(),
            timer,
            labels,
            label_string,
        }
    }
}

impl MetricLabels for NamedTimer {
    #[inline]
    fn labels(&self) -> &Labels {
        &self.labels
    }

    #[inline]
    fn label_string(&self) -> &str {
        &self.label_string
    }
}

// ============================================================================
// Source Trait & Prometheus Formatting Helpers
// ============================================================================

/// Common trait for all Celeborn metrics sources,
/// matching `org.apache.celeborn.common.metrics.source.Source`.
pub trait Source: Send + Sync {
    /// Returns the source name (e.g. `"worker"`, `"system"`, `"ResourceConsumption"`).
    fn source_name(&self) -> &str;

    /// Returns the backing [`MetricRegistry`] for this source.
    fn metric_registry(&self) -> &Arc<MetricRegistry>;

    /// Starts an unlabeled timer identified by `(metrics_name, key)`.
    fn start_timer(&self, metrics_name: &str, key: &str);

    /// Stops an unlabeled timer identified by `(metrics_name, key)`.
    fn stop_timer(&self, metrics_name: &str, key: &str);

    /// Increments an unlabeled counter by `inc_v`.
    fn inc_counter(&self, metrics_name: &str, inc_v: i64);

    /// Renders this source's metrics in Prometheus exposition format,
    /// draining any queued sliding-window timer snapshots and resetting timer reservoirs.
    fn get_metrics(&self) -> String;

    /// Stops background cleanup and clears all registered metrics.
    fn destroy(&self);

    /// Returns the underlying [`AbstractSource`] when available (used by `JsonServlet`).
    fn as_abstract_source(&self) -> Option<&AbstractSource> {
        None
    }

    /// Times the execution of `f` under `(metrics_name, key)`.
    ///
    /// Delegates to [`AbstractSource::sample`] when [`Self::as_abstract_source`] returns `Some`,
    /// and guarantees [`Self::stop_timer`] runs even if `f` unwinds.
    fn sample<T, F>(&self, metrics_name: &str, key: &str, f: F) -> T
    where
        Self: Sized,
        F: FnOnce() -> T,
    {
        if let Some(abstract_source) = self.as_abstract_source() {
            return abstract_source.sample(metrics_name, key, f);
        }

        struct TimerStopGuard<'a, S: Source + ?Sized> {
            source: &'a S,
            metrics_name: &'a str,
            key: &'a str,
        }
        impl<S: Source + ?Sized> Drop for TimerStopGuard<'_, S> {
            fn drop(&mut self) {
                self.source.stop_timer(self.metrics_name, self.key);
            }
        }

        self.start_timer(metrics_name, key);
        let _guard = TimerStopGuard {
            source: self,
            metrics_name,
            key,
        };
        f()
    }
}

/// Normalizes a Celeborn metric key for Prometheus exposition:
/// `metrics_<alphanumeric_or_underscore>_`.
///
/// Matches `AbstractSource.normalizeKey`.
pub fn normalize_key(key: &str) -> String {
    format!("metrics_{}_", NON_ALNUM_REGEX.replace_all(key, "_"))
}

/// Converts nanoseconds to milliseconds rounded to 2 decimal places (`HALF_UP`),
/// matching `AbstractSource.reportNanosAsMills`.
pub fn report_nanos_as_millis(value: f64) -> f64 {
    if !value.is_finite() {
        return 0.0;
    }
    let ms = value / 1_000_000.0;
    let rounded = (ms * 100.0).round() / 100.0;
    if rounded == 0.0 {
        0.0
    } else {
        rounded
    }
}

fn current_timestamp_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis().min(i64::MAX as u128) as i64)
        .unwrap_or(0)
}

fn append_prometheus_entry(
    out: &mut String,
    metric_name: &str,
    label: &str,
    value: impl fmt::Display,
    timestamp_ms: i64,
    prom_type: &str,
) {
    use std::fmt::Write;
    let _ = writeln!(out, "# HELP {metric_name}");
    let _ = writeln!(out, "# TYPE {metric_name} {prom_type}");
    let _ = writeln!(out, "{metric_name}{label} {value} {timestamp_ms}");
}

// ============================================================================
// AbstractSource
// ============================================================================

type TimerEntry = (NamedTimer, Arc<DashMap<String, Instant>>);

/// Base implementation shared by all Celeborn metric sources (`WorkerSource`,
/// `ResourceConsumptionSource`, `RpcSource`, `SystemMiscSource`, `ThreadPoolSource`),
/// matching `AbstractSource.scala`.
pub struct AbstractSource {
    source_name: String,
    role: String,
    metric_registry: Arc<MetricRegistry>,
    metrics_enabled: bool,
    metrics_sliding_window_size: usize,
    metrics_sample_rate: f64,
    metrics_collect_critical_enabled: bool,
    metrics_capacity: usize,
    role_label: (String, String),
    metrics_extra_labels: Labels,
    instance_label: Labels,
    static_labels: Labels,
    static_labels_string: String,
    timer_metrics: Mutex<VecDeque<String>>,
    named_gauges: DashMap<String, NamedGauge>,
    named_timers: Arc<DashMap<String, TimerEntry>>,
    named_counters: DashMap<String, NamedCounter>,
    named_meters: DashMap<String, NamedMeter>,
    named_histograms: DashMap<String, NamedHistogram>,
    cleaner_handle: RwLock<Option<tokio::task::JoinHandle<()>>>,
    destroyed: AtomicBool,
}

impl fmt::Debug for AbstractSource {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AbstractSource")
            .field("source_name", &self.source_name)
            .field("role", &self.role)
            .field("static_labels", &self.static_labels)
            .field("counters", &self.named_counters.len())
            .field("gauges", &self.named_gauges.len())
            .field("meters", &self.named_meters.len())
            .field("histograms", &self.named_histograms.len())
            .field("timers", &self.named_timers.len())
            .finish()
    }
}

impl Drop for AbstractSource {
    fn drop(&mut self) {
        if let Some(handle) = self.cleaner_handle.get_mut().take() {
            handle.abort();
        }
    }
}

impl AbstractSource {
    pub const APPLICATION_LABEL: &'static str = "applicationId";

    /// Creates a new [`AbstractSource`] initialized from `conf` and `role`.
    pub fn new(
        conf: &CelebornConf,
        role: impl Into<String>,
        source_name: impl Into<String>,
    ) -> Self {
        let role = role.into();
        let source_name = source_name.into();
        let metrics_enabled = conf.metrics_system_enable().unwrap_or(true);
        let metrics_sliding_window_size =
            conf.metrics_sliding_window_size().unwrap_or(4096).max(1) as usize;
        let metrics_sample_rate = conf.metrics_sample_rate().unwrap_or(1.0);
        let metrics_collect_critical_enabled =
            conf.metrics_collect_critical_enabled().unwrap_or(false);
        let metrics_capacity = conf.metrics_capacity().unwrap_or(4096).max(0) as usize;

        let role_label = ("role".to_string(), role.clone());
        let metrics_extra_labels: Labels = conf
            .metrics_extra_labels()
            .unwrap_or_default()
            .into_iter()
            .collect();

        let mut instance_label = Labels::new();
        match role.as_str() {
            Role::MASTER => {
                let host = conf.local_host_name();
                let port = conf
                    .get("celeborn.master.http.port")
                    .ok()
                    .and_then(|v| v.parse::<i32>().ok())
                    .unwrap_or(DEFAULT_MASTER_HTTP_PORT);
                instance_label.insert("instance".to_string(), format!("{host}:{port}"));
            }
            Role::WORKER => {
                let host = conf.local_host_name();
                let port = conf.worker_http_port().unwrap_or(DEFAULT_WORKER_HTTP_PORT);
                instance_label.insert("instance".to_string(), format!("{host}:{port}"));
            }
            _ => {}
        }

        let static_labels = merge_labels(
            &metrics_extra_labels,
            &Labels::new(),
            &role_label,
            &instance_label,
        );
        let static_labels_string = format_label_string(&static_labels);

        Self {
            source_name,
            role,
            metric_registry: Arc::new(MetricRegistry::new()),
            metrics_enabled,
            metrics_sliding_window_size,
            metrics_sample_rate,
            metrics_collect_critical_enabled,
            metrics_capacity,
            role_label,
            metrics_extra_labels,
            instance_label,
            static_labels,
            static_labels_string,
            timer_metrics: Mutex::new(VecDeque::new()),
            named_gauges: DashMap::new(),
            named_timers: Arc::new(DashMap::new()),
            named_counters: DashMap::new(),
            named_meters: DashMap::new(),
            named_histograms: DashMap::new(),
            cleaner_handle: RwLock::new(None),
            destroyed: AtomicBool::new(false),
        }
    }

    // ---- Configuration & Label Accessors ----

    #[inline]
    pub fn role(&self) -> &str {
        &self.role
    }

    #[inline]
    pub fn is_metrics_enabled(&self) -> bool {
        self.metrics_enabled
    }

    #[inline]
    pub fn metrics_sliding_window_size(&self) -> usize {
        self.metrics_sliding_window_size
    }

    #[inline]
    pub fn metrics_sample_rate(&self) -> f64 {
        self.metrics_sample_rate
    }

    #[inline]
    pub fn metrics_collect_critical_enabled(&self) -> bool {
        self.metrics_collect_critical_enabled
    }

    #[inline]
    pub fn metrics_capacity(&self) -> usize {
        self.metrics_capacity
    }

    #[inline]
    pub fn static_labels(&self) -> &Labels {
        &self.static_labels
    }

    #[inline]
    pub fn static_labels_string(&self) -> &str {
        &self.static_labels_string
    }

    #[inline]
    pub fn extra_labels(&self) -> &Labels {
        &self.metrics_extra_labels
    }

    #[inline]
    pub fn instance_label(&self) -> &Labels {
        &self.instance_label
    }

    #[inline]
    pub fn application_label(&self) -> &'static str {
        Self::APPLICATION_LABEL
    }

    /// Merges extra labels, metric-specific `labels`, `role`, and `instance` labels
    /// in the exact precedence order of `AbstractSource.labelsWithCustomizedLabels`.
    pub fn labels_with_customized_labels(&self, labels: &Labels) -> Labels {
        merge_labels(
            &self.metrics_extra_labels,
            labels,
            &self.role_label,
            &self.instance_label,
        )
    }

    /// Builds the internal deduplication key `metricsName{k="v",...}`,
    /// matching `AbstractSource.metricNameWithCustomizedLabels`.
    #[inline]
    fn metric_name_cow<'a>(&self, metrics_name: &'a str, labels: &Labels) -> Cow<'a, str> {
        if labels.is_empty() && self.static_labels_string.is_empty() {
            Cow::Borrowed(metrics_name)
        } else {
            Cow::Owned(self.metric_name_with_customized_labels(metrics_name, labels))
        }
    }

    pub fn metric_name_with_customized_labels(
        &self,
        metrics_name: &str,
        labels: &Labels,
    ) -> String {
        if labels.is_empty() {
            format!("{metrics_name}{}", self.static_labels_string)
        } else {
            let merged = self.labels_with_customized_labels(labels);
            format!("{metrics_name}{}", format_label_string(&merged))
        }
    }

    // ---- Registration: Gauges ----

    /// Registers an unlabeled closure-backed gauge (idempotent via put-if-absent).
    pub fn add_gauge<F, T>(&self, name: impl Into<String>, f: F)
    where
        F: Fn() -> T + Send + Sync + 'static,
        T: Into<GaugeValue>,
    {
        self.add_gauge_with_labels(name, Labels::new(), f);
    }

    /// Registers a labeled closure-backed gauge (idempotent via put-if-absent).
    pub fn add_gauge_with_labels<F, T>(&self, name: impl Into<String>, labels: Labels, f: F)
    where
        F: Fn() -> T + Send + Sync + 'static,
        T: Into<GaugeValue>,
    {
        let gauge: Arc<dyn Gauge> = Arc::new(FnGauge::new(f));
        self.add_gauge_metric(name, labels, gauge);
    }

    /// Registers an arbitrary [`Gauge`] trait object under `(name, labels)`.
    pub fn add_gauge_metric(&self, name: impl Into<String>, labels: Labels, gauge: Arc<dyn Gauge>) {
        let name = name.into();
        let metric_name_with_label = self.metric_name_with_customized_labels(&name, &labels);
        let merged_labels = self.labels_with_customized_labels(&labels);
        let registered = self.metric_registry.gauge(&metric_name_with_label, gauge);
        self.named_gauges
            .entry(metric_name_with_label)
            .or_insert_with(|| NamedGauge::new(name, registered, merged_labels));
    }

    pub fn gauge_exists(&self, name: &str, labels: &Labels) -> bool {
        let key = self.metric_name_with_customized_labels(name, labels);
        self.named_gauges.contains_key(&key)
    }

    // ---- Registration: Meters ----

    /// Registers an unlabeled meter with a custom count supplier.
    pub fn add_meter<F>(&self, name: impl Into<String>, f: F)
    where
        F: Fn() -> i64 + Send + Sync + 'static,
    {
        self.add_meter_with_labels(name, Labels::new(), f);
    }

    /// Registers a labeled meter with a custom count supplier.
    pub fn add_meter_with_labels<F>(&self, name: impl Into<String>, labels: Labels, f: F)
    where
        F: Fn() -> i64 + Send + Sync + 'static,
    {
        let meter = Arc::new(Meter::with_count_supplier(f));
        self.add_meter_metric(name, labels, meter);
    }

    /// Registers an explicit [`Meter`] instance under `(name, labels)`.
    pub fn add_meter_metric(&self, name: impl Into<String>, labels: Labels, meter: Arc<Meter>) {
        let name = name.into();
        let metric_name_with_label = self.metric_name_with_customized_labels(&name, &labels);
        let merged_labels = self.labels_with_customized_labels(&labels);
        let registered = self
            .metric_registry
            .meter_with(&metric_name_with_label, meter);
        self.named_meters
            .entry(metric_name_with_label)
            .or_insert_with(|| NamedMeter::new(name, registered, merged_labels));
    }

    // ---- Registration: Counters ----

    pub fn add_counter(&self, name: impl Into<String>) {
        self.add_counter_with_labels(name, Labels::new());
    }

    pub fn add_counter_with_labels(&self, name: impl Into<String>, labels: Labels) {
        let name = name.into();
        let metric_name_with_label = self.metric_name_with_customized_labels(&name, &labels);
        let merged_labels = self.labels_with_customized_labels(&labels);
        self.named_counters
            .entry(metric_name_with_label.clone())
            .or_insert_with(|| {
                let counter = self.metric_registry.counter(&metric_name_with_label);
                NamedCounter::new(name, counter, merged_labels)
            });
    }

    // ---- Registration: Histograms ----

    pub fn add_histogram(&self, name: impl Into<String>) {
        self.add_histogram_with_labels(name, Labels::new());
    }

    pub fn add_histogram_with_labels(&self, name: impl Into<String>, labels: Labels) {
        let name = name.into();
        let metric_name_with_label = self.metric_name_with_customized_labels(&name, &labels);
        let merged_labels = self.labels_with_customized_labels(&labels);
        self.named_histograms
            .entry(metric_name_with_label.clone())
            .or_insert_with(|| {
                let histogram = self
                    .metric_registry
                    .histogram(&metric_name_with_label, self.metrics_sliding_window_size);
                NamedHistogram::new(name, histogram, merged_labels)
            });
    }

    // ---- Registration: Timers ----

    pub fn add_timer(&self, name: impl Into<String>) {
        self.add_timer_with_labels(name, Labels::new());
    }

    pub fn add_timer_with_labels(&self, name: impl Into<String>, labels: Labels) {
        let name = name.into();
        let metric_name_with_label = self.metric_name_with_customized_labels(&name, &labels);
        let merged_labels = self.labels_with_customized_labels(&labels);
        self.named_timers
            .entry(metric_name_with_label.clone())
            .or_insert_with(|| {
                let timer = self
                    .metric_registry
                    .timer(&metric_name_with_label, self.metrics_sliding_window_size);
                let named = NamedTimer::new(name, timer, merged_labels);
                (named, Arc::new(DashMap::new()))
            });
    }

    // ---- Metric Listings & Lookups ----

    pub fn counters(&self) -> Vec<NamedCounter> {
        self.named_counters
            .iter()
            .map(|e| e.value().clone())
            .collect()
    }

    pub fn gauges(&self) -> Vec<NamedGauge> {
        self.named_gauges
            .iter()
            .map(|e| e.value().clone())
            .collect()
    }

    pub fn meters(&self) -> Vec<NamedMeter> {
        self.named_meters
            .iter()
            .map(|e| e.value().clone())
            .collect()
    }

    pub fn histograms(&self) -> Vec<NamedHistogram> {
        self.named_histograms
            .iter()
            .map(|e| e.value().clone())
            .collect()
    }

    pub fn timers(&self) -> Vec<NamedTimer> {
        self.named_timers
            .iter()
            .map(|e| e.value().0.clone())
            .collect()
    }

    pub fn get_counter(&self, name: &str, labels: &Labels) -> Option<NamedCounter> {
        let key = self.metric_name_with_customized_labels(name, labels);
        self.named_counters.get(&key).map(|e| e.value().clone())
    }

    pub fn get_counter_count(&self, name: &str) -> Option<i64> {
        self.get_counter(name, &Labels::new())
            .map(|nc| nc.counter.count())
    }

    pub fn get_gauge(&self, name: &str, labels: &Labels) -> Option<NamedGauge> {
        let key = self.metric_name_with_customized_labels(name, labels);
        self.named_gauges.get(&key).map(|e| e.value().clone())
    }

    pub fn get_meter(&self, name: &str, labels: &Labels) -> Option<NamedMeter> {
        let key = self.metric_name_with_customized_labels(name, labels);
        self.named_meters.get(&key).map(|e| e.value().clone())
    }

    pub fn get_histogram(&self, name: &str, labels: &Labels) -> Option<NamedHistogram> {
        let key = self.metric_name_with_customized_labels(name, labels);
        self.named_histograms.get(&key).map(|e| e.value().clone())
    }

    pub fn get_timer(&self, name: &str, labels: &Labels) -> Option<NamedTimer> {
        let key = self.metric_name_with_customized_labels(name, labels);
        self.named_timers.get(&key).map(|e| e.value().0.clone())
    }

    // ---- Removal ----

    pub fn remove_metric(&self, name: &str, labels: &Labels) -> String {
        let key = self.metric_name_with_customized_labels(name, labels);
        self.metric_registry.remove(&key);
        key
    }

    pub fn remove_counter(&self, name: &str, labels: &Labels) {
        let key = self.remove_metric(name, labels);
        self.named_counters.remove(&key);
    }

    pub fn remove_gauge(&self, name: &str) {
        self.remove_gauge_with_labels(name, &Labels::new());
    }

    pub fn remove_gauge_with_labels(&self, name: &str, labels: &Labels) {
        let key = self.remove_metric(name, labels);
        self.named_gauges.remove(&key);
    }

    pub fn remove_timer(&self, name: &str) {
        self.remove_timer_with_labels(name, &Labels::new());
    }

    pub fn remove_timer_with_labels(&self, name: &str, labels: &Labels) {
        let key = self.remove_metric(name, labels);
        self.named_timers.remove(&key);
    }

    pub fn remove_histogram(&self, name: &str, labels: &Labels) {
        let key = self.remove_metric(name, labels);
        self.named_histograms.remove(&key);
    }

    pub fn remove_meter(&self, name: &str, labels: &Labels) {
        let key = self.remove_metric(name, labels);
        self.named_meters.remove(&key);
    }

    // ---- Sampling & Recording ----

    pub fn need_sample(&self) -> bool {
        if self.metrics_sample_rate >= 1.0 {
            true
        } else if self.metrics_sample_rate <= 0.0 {
            false
        } else {
            rand::random::<f64>() <= self.metrics_sample_rate
        }
    }

    #[inline]
    pub fn should_sample_timer(&self) -> bool {
        self.metrics_enabled && self.need_sample()
    }

    /// Times the execution of `f` under unlabeled `metrics_name` without allocating an active
    /// timer key or touching `active_map`, preserving exact sliding-window snapshot semantics in
    /// both metrics-enabled and metrics-disabled modes.
    pub fn time_sampled<T, F>(&self, metrics_name: &str, f: F) -> T
    where
        F: FnOnce() -> T,
    {
        struct InlineTimerGuard<'a> {
            source: &'a AbstractSource,
            metrics_name: &'a str,
            start: Option<Instant>,
        }
        impl Drop for InlineTimerGuard<'_> {
            fn drop(&mut self) {
                if let Some(start) = self.start {
                    self.source
                        .record_timer_duration(self.metrics_name, start.elapsed());
                }
            }
        }

        let start = self.should_sample_timer().then(Instant::now);
        let _guard = InlineTimerGuard {
            source: self,
            metrics_name,
            start,
        };
        f()
    }

    /// Records a pre-measured `elapsed` duration directly onto unlabeled `metrics_name` without
    /// allocating an active-timer key or inserting/removing from the active timer map.
    pub fn record_timer_duration(&self, metrics_name: &str, elapsed: Duration) {
        if !self.metrics_enabled {
            return;
        }
        let empty = Labels::new();
        let metric_name = self.metric_name_cow(metrics_name, &empty);
        let maybe_snapshot = {
            if let Some(pair) = self.named_timers.get(metric_name.as_ref()) {
                let (named_timer, _) = pair.value();
                named_timer.timer.update(elapsed);
                let count = named_timer.timer.count();
                let window = self.metrics_sliding_window_size as i64;
                if window > 0 && count > 0 && count % window == 0 {
                    Some(named_timer.clone())
                } else {
                    None
                }
            } else {
                warn!("Metric {metric_name} not found!");
                None
            }
        };

        if let Some(named_timer) = maybe_snapshot {
            self.add_timer_metrics(&named_timer);
        }
    }

    /// Times the execution of `f` under `(metrics_name, key)` with custom `labels`.
    /// Stops the timer even if `f` unwinds.
    pub fn sample_with_labels<T, F>(
        &self,
        metrics_name: &str,
        key: &str,
        labels: &Labels,
        f: F,
    ) -> T
    where
        F: FnOnce() -> T,
    {
        struct TimerStopGuard<'a> {
            source: &'a AbstractSource,
            metrics_name: &'a str,
            key: &'a str,
            labels: &'a Labels,
            active: bool,
        }
        impl Drop for TimerStopGuard<'_> {
            fn drop(&mut self) {
                if self.active {
                    self.source
                        .do_stop_timer(self.metrics_name, self.key, self.labels);
                }
            }
        }

        let should_sample = self.metrics_enabled && self.need_sample();
        if should_sample {
            self.do_start_timer(metrics_name, key, labels);
        }
        let _guard = TimerStopGuard {
            source: self,
            metrics_name,
            key,
            labels,
            active: should_sample,
        };
        f()
    }

    pub fn start_timer_with_labels(&self, metrics_name: &str, key: &str, labels: &Labels) {
        if self.metrics_enabled && self.need_sample() {
            self.do_start_timer(metrics_name, key, labels);
        }
    }

    pub fn stop_timer_with_labels(&self, metrics_name: &str, key: &str, labels: &Labels) {
        if self.metrics_enabled {
            self.do_stop_timer(metrics_name, key, labels);
        }
    }

    pub fn do_start_timer(&self, metrics_name: &str, key: &str, labels: &Labels) {
        let metric_name_with_label = self.metric_name_with_customized_labels(metrics_name, labels);
        if let Some(pair) = self.named_timers.get(&metric_name_with_label) {
            pair.value().1.insert(key.to_string(), Instant::now());
        } else {
            warn!("Metric {metric_name_with_label} not found!");
        }
    }

    pub fn do_stop_timer(&self, metrics_name: &str, key: &str, labels: &Labels) {
        let metric_name_with_label = self.metric_name_with_customized_labels(metrics_name, labels);
        let maybe_snapshot = {
            if let Some(pair) = self.named_timers.get(&metric_name_with_label) {
                let (named_timer, active_map) = pair.value();
                if let Some((_, start_time)) = active_map.remove(key) {
                    named_timer.timer.update(start_time.elapsed());
                    let count = named_timer.timer.count();
                    let window = self.metrics_sliding_window_size as i64;
                    if window > 0 && count > 0 && count % window == 0 {
                        Some(named_timer.clone())
                    } else {
                        None
                    }
                } else {
                    None
                }
            } else {
                warn!("Metric {metric_name_with_label} not found!");
                None
            }
        };

        if let Some(named_timer) = maybe_snapshot {
            self.add_timer_metrics(&named_timer);
        }
    }

    /// Directly records a duration in nanoseconds on an unlabeled timer,
    /// auto-registering the timer if not already present (matching `AbstractSource.updateTimer`).
    pub fn update_timer(&self, metrics_name: &str, value_nanos: i64) {
        self.update_timer_with_labels(metrics_name, value_nanos, Labels::new());
    }

    /// Directly records a duration in nanoseconds on a labeled timer,
    /// auto-registering the timer if not already present.
    pub fn update_timer_with_labels(&self, metrics_name: &str, value_nanos: i64, labels: Labels) {
        if !self.metrics_enabled {
            return;
        }
        let metric_name_with_label = self.metric_name_with_customized_labels(metrics_name, &labels);
        if !self.named_timers.contains_key(&metric_name_with_label) {
            self.add_timer_with_labels(metrics_name, labels);
        }
        if let Some(pair) = self.named_timers.get(&metric_name_with_label) {
            pair.value().0.timer.update_nanos(value_nanos);
        }
    }

    pub fn inc_counter_one(&self, metrics_name: &str) {
        if !self.metrics_enabled {
            return;
        }
        self.inc_counter_with_labels(metrics_name, 1, &Labels::new());
    }

    pub fn inc_counter_with_labels(&self, metrics_name: &str, inc_v: i64, labels: &Labels) {
        if !self.metrics_enabled {
            return;
        }
        let metric_name = self.metric_name_cow(metrics_name, labels);
        if let Some(counter) = self.named_counters.get(metric_name.as_ref()) {
            counter.value().counter.inc_by(inc_v);
        } else {
            warn!("Metric {metric_name} not found!");
        }
    }

    pub fn update_histogram(&self, name: &str, value: i64) {
        if !self.metrics_enabled {
            return;
        }
        self.update_histogram_with_labels(name, &Labels::new(), value);
    }

    pub fn update_histogram_with_labels(&self, name: &str, labels: &Labels, value: i64) {
        if !self.metrics_enabled {
            return;
        }
        let metric_name = self.metric_name_cow(name, labels);
        if let Some(hist) = self.named_histograms.get(metric_name.as_ref()) {
            hist.value().histogram.update(value);
        } else {
            warn!("Metric {metric_name} not found!");
        }
    }

    // ---- Timer Queue & Stale Entry Cleaner ----

    pub fn add_timer_metrics(&self, named_timer: &NamedTimer) {
        let formatted = self.get_timer_metrics(named_timer);
        let cap = self
            .metrics_capacity
            .saturating_mul(2)
            .max(MIN_TIMER_QUEUE_CAP);
        let mut queue = self.timer_metrics.lock();
        if queue.len() >= cap {
            queue.pop_front();
        }
        queue.push_back(formatted);
    }

    pub fn get_and_clear_timer_metrics(&self) -> Vec<String> {
        let mut queue = self.timer_metrics.lock();
        queue.drain(..).collect()
    }

    /// Removes stale in-flight timer start timestamps (>15 min old) when a timer's
    /// in-flight map exceeds 5000 entries, matching `AbstractSource.clearOldValues`.
    pub fn clear_old_timer_values(&self) {
        Self::clear_old_values_in_timers(
            &self.named_timers,
            STALE_TIMER_MAP_THRESHOLD,
            STALE_TIMER_AGE,
        );
    }

    fn clear_old_values_in_timers(
        named_timers: &DashMap<String, TimerEntry>,
        size_threshold: usize,
        max_age: Duration,
    ) {
        let maps: Vec<Arc<DashMap<String, Instant>>> = named_timers
            .iter()
            .map(|e| Arc::clone(&e.value().1))
            .collect();
        let now = Instant::now();
        for map in maps {
            if map.len() > size_threshold {
                map.retain(|_, start| now.saturating_duration_since(*start) <= max_age);
            }
        }
    }

    /// Starts the periodic 10-minute cleaner task if running inside a Tokio runtime.
    pub fn start_cleaner(&self) {
        if self.destroyed.load(Ordering::Acquire) {
            return;
        }
        let mut slot = self.cleaner_handle.write();
        if slot.is_some() {
            return;
        }
        if let Ok(handle) = tokio::runtime::Handle::try_current() {
            let timers = Arc::clone(&self.named_timers);
            let task = handle.spawn(async move {
                let mut interval = tokio::time::interval(CLEANER_INTERVAL);
                // First tick fires immediately; skip it so the first cleanup happens after 10 min.
                interval.tick().await;
                loop {
                    interval.tick().await;
                    Self::clear_old_values_in_timers(
                        &timers,
                        STALE_TIMER_MAP_THRESHOLD,
                        STALE_TIMER_AGE,
                    );
                }
            });
            *slot = Some(task);
        }
    }

    // ---- Prometheus Exposition Formatting ----

    pub fn get_counter_metrics(&self, nc: &NamedCounter) -> String {
        self.format_counter_metrics_at(nc, current_timestamp_ms())
    }

    fn format_counter_metrics_at(&self, nc: &NamedCounter, timestamp_ms: i64) -> String {
        let mut out = String::new();
        let metric_name = format!("{}Count", normalize_key(&nc.name));
        append_prometheus_entry(
            &mut out,
            &metric_name,
            nc.label_string(),
            nc.counter.count(),
            timestamp_ms,
            "counter",
        );
        out
    }

    pub fn get_gauge_metrics(&self, ng: &NamedGauge) -> String {
        self.format_gauge_metrics_at(ng, current_timestamp_ms())
    }

    fn format_gauge_metrics_at(&self, ng: &NamedGauge, timestamp_ms: i64) -> String {
        let mut out = String::new();
        let metric_name = format!("{}Value", normalize_key(&ng.name));
        append_prometheus_entry(
            &mut out,
            &metric_name,
            ng.label_string(),
            ng.gauge.value(),
            timestamp_ms,
            "gauge",
        );
        out
    }

    pub fn get_meter_metrics(&self, nm: &NamedMeter) -> String {
        self.format_meter_metrics_at(nm, current_timestamp_ms())
    }

    fn format_meter_metrics_at(&self, nm: &NamedMeter, timestamp_ms: i64) -> String {
        let mut out = String::new();
        let prefix = normalize_key(&nm.name);
        let label = nm.label_string();
        append_prometheus_entry(
            &mut out,
            &format!("{prefix}Count"),
            label,
            nm.meter.count(),
            timestamp_ms,
            "counter",
        );
        append_prometheus_entry(
            &mut out,
            &format!("{prefix}MeanRate"),
            label,
            nm.meter.mean_rate(),
            timestamp_ms,
            "gauge",
        );
        append_prometheus_entry(
            &mut out,
            &format!("{prefix}OneMinuteRate"),
            label,
            nm.meter.one_minute_rate(),
            timestamp_ms,
            "gauge",
        );
        append_prometheus_entry(
            &mut out,
            &format!("{prefix}FiveMinuteRate"),
            label,
            nm.meter.five_minute_rate(),
            timestamp_ms,
            "gauge",
        );
        append_prometheus_entry(
            &mut out,
            &format!("{prefix}FifteenMinuteRate"),
            label,
            nm.meter.fifteen_minute_rate(),
            timestamp_ms,
            "gauge",
        );
        out
    }

    pub fn get_histogram_metrics(&self, nh: &NamedHistogram) -> String {
        self.format_histogram_metrics_at(nh, current_timestamp_ms())
    }

    fn format_histogram_metrics_at(&self, nh: &NamedHistogram, timestamp_ms: i64) -> String {
        let mut out = String::new();
        let snapshot = nh.histogram.snapshot();
        let prefix = normalize_key(&nh.name);
        let label = nh.label_string();
        append_prometheus_entry(
            &mut out,
            &format!("{prefix}Count"),
            label,
            nh.histogram.count(),
            timestamp_ms,
            "counter",
        );
        append_prometheus_entry(
            &mut out,
            &format!("{prefix}Max"),
            label,
            snapshot.max(),
            timestamp_ms,
            "gauge",
        );
        append_prometheus_entry(
            &mut out,
            &format!("{prefix}Mean"),
            label,
            snapshot.mean(),
            timestamp_ms,
            "gauge",
        );
        append_prometheus_entry(
            &mut out,
            &format!("{prefix}Min"),
            label,
            snapshot.min(),
            timestamp_ms,
            "gauge",
        );
        append_prometheus_entry(
            &mut out,
            &format!("{prefix}50thPercentile"),
            label,
            snapshot.median(),
            timestamp_ms,
            "gauge",
        );
        append_prometheus_entry(
            &mut out,
            &format!("{prefix}75thPercentile"),
            label,
            snapshot.p75(),
            timestamp_ms,
            "gauge",
        );
        append_prometheus_entry(
            &mut out,
            &format!("{prefix}95thPercentile"),
            label,
            snapshot.p95(),
            timestamp_ms,
            "gauge",
        );
        append_prometheus_entry(
            &mut out,
            &format!("{prefix}98thPercentile"),
            label,
            snapshot.p98(),
            timestamp_ms,
            "gauge",
        );
        append_prometheus_entry(
            &mut out,
            &format!("{prefix}99thPercentile"),
            label,
            snapshot.p99(),
            timestamp_ms,
            "gauge",
        );
        append_prometheus_entry(
            &mut out,
            &format!("{prefix}999thPercentile"),
            label,
            snapshot.p999(),
            timestamp_ms,
            "gauge",
        );
        out
    }

    pub fn get_timer_metrics(&self, nt: &NamedTimer) -> String {
        self.format_timer_metrics_at(nt, current_timestamp_ms())
    }

    fn format_timer_metrics_at(&self, nt: &NamedTimer, timestamp_ms: i64) -> String {
        let mut out = String::new();
        let snapshot = nt.timer.snapshot();
        let prefix = normalize_key(&nt.name);
        let label = nt.label_string();
        append_prometheus_entry(
            &mut out,
            &format!("{prefix}Count"),
            label,
            nt.timer.count(),
            timestamp_ms,
            "counter",
        );
        append_prometheus_entry(
            &mut out,
            &format!("{prefix}Max"),
            label,
            report_nanos_as_millis(snapshot.max() as f64),
            timestamp_ms,
            "gauge",
        );
        append_prometheus_entry(
            &mut out,
            &format!("{prefix}Mean"),
            label,
            report_nanos_as_millis(snapshot.mean()),
            timestamp_ms,
            "gauge",
        );
        append_prometheus_entry(
            &mut out,
            &format!("{prefix}Min"),
            label,
            report_nanos_as_millis(snapshot.min() as f64),
            timestamp_ms,
            "gauge",
        );
        append_prometheus_entry(
            &mut out,
            &format!("{prefix}50thPercentile"),
            label,
            report_nanos_as_millis(snapshot.median()),
            timestamp_ms,
            "gauge",
        );
        append_prometheus_entry(
            &mut out,
            &format!("{prefix}75thPercentile"),
            label,
            report_nanos_as_millis(snapshot.p75()),
            timestamp_ms,
            "gauge",
        );
        append_prometheus_entry(
            &mut out,
            &format!("{prefix}95thPercentile"),
            label,
            report_nanos_as_millis(snapshot.p95()),
            timestamp_ms,
            "gauge",
        );
        append_prometheus_entry(
            &mut out,
            &format!("{prefix}98thPercentile"),
            label,
            report_nanos_as_millis(snapshot.p98()),
            timestamp_ms,
            "gauge",
        );
        append_prometheus_entry(
            &mut out,
            &format!("{prefix}99thPercentile"),
            label,
            report_nanos_as_millis(snapshot.p99()),
            timestamp_ms,
            "gauge",
        );
        append_prometheus_entry(
            &mut out,
            &format!("{prefix}999thPercentile"),
            label,
            report_nanos_as_millis(snapshot.p999()),
            timestamp_ms,
            "gauge",
        );
        out
    }

    pub fn get_all_metrics_num(&self) -> usize {
        self.timer_metrics.lock().len()
            + self.named_timers.len()
            + self.named_meters.len()
            + self.named_gauges.len()
            + self.named_counters.len()
    }
}

impl Source for AbstractSource {
    #[inline]
    fn source_name(&self) -> &str {
        &self.source_name
    }

    #[inline]
    fn metric_registry(&self) -> &Arc<MetricRegistry> {
        &self.metric_registry
    }

    fn start_timer(&self, metrics_name: &str, key: &str) {
        self.start_timer_with_labels(metrics_name, key, &Labels::new());
    }

    fn stop_timer(&self, metrics_name: &str, key: &str) {
        self.stop_timer_with_labels(metrics_name, key, &Labels::new());
    }

    fn inc_counter(&self, metrics_name: &str, inc_v: i64) {
        self.inc_counter_with_labels(metrics_name, inc_v, &Labels::new());
    }

    fn sample<T, F>(&self, metrics_name: &str, key: &str, f: F) -> T
    where
        Self: Sized,
        F: FnOnce() -> T,
    {
        self.sample_with_labels(metrics_name, key, &Labels::new(), f)
    }

    fn get_metrics(&self) -> String {
        let mut left = self.metrics_capacity;
        let mut sb = String::new();

        for s in self.get_and_clear_timer_metrics() {
            if left == 0 {
                break;
            }
            sb.push_str(&s);
            left -= 1;
        }

        for t in self.timers() {
            if left == 0 {
                break;
            }
            sb.push_str(&self.get_timer_metrics(&t));
            t.timer.reset_reservoir();
            left -= 1;
        }

        for h in self.histograms() {
            if left == 0 {
                break;
            }
            sb.push_str(&self.get_histogram_metrics(&h));
            left -= 1;
        }

        for m in self.meters() {
            if left == 0 {
                break;
            }
            sb.push_str(&self.get_meter_metrics(&m));
            left -= 1;
        }

        for g in self.gauges() {
            if left == 0 {
                break;
            }
            sb.push_str(&self.get_gauge_metrics(&g));
            left -= 1;
        }

        for c in self.counters() {
            if left == 0 {
                break;
            }
            sb.push_str(&self.get_counter_metrics(&c));
            left -= 1;
        }

        if left == 0 {
            warn!(
                "The number of metrics exceed the output metrics strings capacity! All metrics Num: {}",
                self.get_all_metrics_num()
            );
        }

        sb
    }

    fn destroy(&self) {
        self.destroyed.store(true, Ordering::Release);
        if let Some(handle) = self.cleaner_handle.write().take() {
            handle.abort();
        }
        self.named_counters.clear();
        self.named_gauges.clear();
        self.named_meters.clear();
        self.named_timers.clear();
        self.timer_metrics.lock().clear();
        self.named_histograms.clear();
        self.metric_registry.remove_matching(|_| true);
    }

    fn as_abstract_source(&self) -> Option<&AbstractSource> {
        Some(self)
    }
}

fn merge_labels(
    extra: &Labels,
    metric: &Labels,
    role_label: &(String, String),
    instance_label: &Labels,
) -> Labels {
    let mut merged = extra.clone();
    for (k, v) in metric {
        merged.insert(k.clone(), v.clone());
    }
    merged.insert(role_label.0.clone(), role_label.1.clone());
    for (k, v) in instance_label {
        merged.insert(k.clone(), v.clone());
    }
    merged
}

// ============================================================================
// Tests
// ============================================================================

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;
    use tempfile::TempDir;

    fn test_conf() -> CelebornConf {
        let conf = CelebornConf::new();
        conf.set("celeborn.worker.http.port", "9096").unwrap();
        conf
    }

    #[test]
    fn metric_labels_formatting_and_sorting() {
        let empty = Labels::new();
        assert_eq!(format_label_string(&empty), "{}");

        let mut labels = Labels::new();
        labels.insert("role".to_string(), "Worker".to_string());
        labels.insert("instance".to_string(), "127.0.0.1:9096".to_string());
        labels.insert("applicationId".to_string(), "app-1".to_string());
        assert_eq!(
            format_label_string(&labels),
            r#"{applicationId="app-1",instance="127.0.0.1:9096",role="Worker"}"#
        );

        // Verify sorting on the formatted `k="v"` pair matches Scala's `toArray.sorted`:
        // `"` (0x22) < `_` (0x5f), so `a="1"` sorts before `a_b="2"`.
        let mut prefix_labels = Labels::new();
        prefix_labels.insert("a_b".to_string(), "2".to_string());
        prefix_labels.insert("a".to_string(), "1".to_string());
        assert_eq!(format_label_string(&prefix_labels), r#"{a="1",a_b="2"}"#);
    }

    #[test]
    fn metrics_utils_polling_period_validation() {
        assert!(MetricsUtils::check_minimal_polling_period(TimeUnit::Seconds, 1).is_ok());
        assert!(MetricsUtils::check_minimal_polling_period(TimeUnit::Seconds, 10).is_ok());
        assert!(MetricsUtils::check_minimal_polling_period(TimeUnit::Minutes, 1).is_ok());
        assert!(MetricsUtils::check_minimal_polling_period(TimeUnit::Milliseconds, 1000).is_ok());

        assert!(MetricsUtils::check_minimal_polling_period(TimeUnit::Seconds, 0).is_err());
        assert!(MetricsUtils::check_minimal_polling_period(TimeUnit::Milliseconds, 999).is_err());
        assert!(
            MetricsUtils::check_minimal_polling_period(TimeUnit::Microseconds, 500_000).is_err()
        );
        assert!(MetricsUtils::check_minimal_polling_period(TimeUnit::Nanoseconds, 100).is_err());

        assert_eq!(
            MetricsUtils::parse_time_unit("seconds").unwrap(),
            TimeUnit::Seconds
        );
        assert_eq!(
            MetricsUtils::parse_time_unit("MILLISECONDS").unwrap(),
            TimeUnit::Milliseconds
        );
        assert!(MetricsUtils::parse_time_unit("fortnights").is_err());
    }

    #[test]
    fn metrics_config_wildcards_file_and_precedence() {
        let dir = TempDir::new().unwrap();
        let props_path = dir.path().join("metrics.properties");
        fs::write(
            &props_path,
            r#"
*.sink.prometheusServlet.class=org.apache.celeborn.common.metrics.sink.PrometheusServlet
*.sink.csv.period=10
*.sink.csv.unit=SECONDS
worker.sink.csv.period=30
worker.sink.csv.directory=/tmp/worker-csv
"#,
        )
        .unwrap();

        let conf = CelebornConf::new();
        conf.set(
            "celeborn.metrics.conf",
            props_path.to_string_lossy().as_ref(),
        )
        .unwrap();
        // Conf overrides file properties and adds a wildcard default + instance override.
        conf.set("celeborn.metrics.conf.*.sink.csv.unit", "MINUTES")
            .unwrap();
        conf.set(
            "celeborn.metrics.conf.*.sink.jsonServlet.class",
            "org.apache.celeborn.common.metrics.sink.JsonServlet",
        )
        .unwrap();
        conf.set("celeborn.metrics.conf.worker.sink.csv.period", "60")
            .unwrap();

        let mc = MetricsConfig::initialized(conf);

        let worker_props = mc.get_instance("worker");
        assert_eq!(
            worker_props
                .get("sink.prometheusServlet.class")
                .map(String::as_str),
            Some("org.apache.celeborn.common.metrics.sink.PrometheusServlet")
        );
        assert_eq!(
            worker_props
                .get("sink.jsonServlet.class")
                .map(String::as_str),
            Some("org.apache.celeborn.common.metrics.sink.JsonServlet")
        );
        assert_eq!(
            worker_props.get("sink.csv.period").map(String::as_str),
            Some("60")
        );
        assert_eq!(
            worker_props.get("sink.csv.unit").map(String::as_str),
            Some("MINUTES")
        );
        assert_eq!(
            worker_props.get("sink.csv.directory").map(String::as_str),
            Some("/tmp/worker-csv")
        );

        // Unknown instance falls back to `*` defaults.
        let master_props = mc.get_instance("master");
        assert_eq!(
            master_props.get("sink.csv.period").map(String::as_str),
            Some("10")
        );
        assert_eq!(
            master_props.get("sink.csv.unit").map(String::as_str),
            Some("MINUTES")
        );
        assert!(!master_props.contains_key("sink.csv.directory"));

        // Sub-property extraction matching MetricsSystem.SINK_REGEX.
        let sink_re = Regex::new(r"^sink\.(.+)\.(.+)").unwrap();
        let sinks = MetricsConfig::sub_properties(&worker_props, &sink_re);
        assert_eq!(sinks["csv"].get("period").map(String::as_str), Some("60"));
        assert_eq!(
            sinks["prometheusServlet"].get("class").map(String::as_str),
            Some("org.apache.celeborn.common.metrics.sink.PrometheusServlet")
        );
    }

    #[test]
    fn metrics_config_discovers_default_file_via_env_and_handles_missing_file() {
        let dir = TempDir::new().unwrap();
        fs::write(
            dir.path().join("metrics.properties"),
            "*.sink.loggerSink.class=org.apache.celeborn.common.metrics.sink.LoggerSink\n",
        )
        .unwrap();

        let dir_str = dir.path().to_string_lossy().into_owned();
        let conf = CelebornConf::with_env(move |k| {
            if k == "CELEBORN_CONF_DIR" {
                Some(dir_str.clone())
            } else {
                None
            }
        });
        let mc = MetricsConfig::initialized(conf);
        let worker = mc.get_instance("worker");
        assert_eq!(
            worker.get("sink.loggerSink.class").map(String::as_str),
            Some("org.apache.celeborn.common.metrics.sink.LoggerSink")
        );

        // Missing explicit metrics.properties logs error without panicking.
        let missing_conf = CelebornConf::new();
        missing_conf
            .set("celeborn.metrics.conf", "/nonexistent/metrics.properties")
            .unwrap();
        missing_conf
            .set("celeborn.metrics.conf.*.sink.csv.period", "5")
            .unwrap();
        let mc2 = MetricsConfig::initialized(missing_conf);
        assert_eq!(
            mc2.get_instance("worker")
                .get("sink.csv.period")
                .map(String::as_str),
            Some("5")
        );
    }

    #[test]
    fn resettable_sliding_window_reservoir_and_snapshot() {
        let res = ResettableSlidingWindowReservoir::new(3);
        assert_eq!(res.size(), 0);
        let empty_snap = res.snapshot();
        assert_eq!(empty_snap.size(), 0);
        assert_eq!(empty_snap.min(), 0);
        assert_eq!(empty_snap.max(), 0);
        assert_eq!(empty_snap.mean(), 0.0);
        assert_eq!(empty_snap.median(), 0.0);

        res.update(10);
        res.update(30);
        assert_eq!(res.size(), 2);
        let snap2 = res.snapshot();
        assert_eq!(snap2.min(), 10);
        assert_eq!(snap2.max(), 30);
        assert_eq!(snap2.mean(), 20.0);
        assert_eq!(snap2.median(), 20.0);

        res.update(20);
        assert_eq!(res.size(), 3);
        // Overwrites oldest slot (10 -> 40), window now holds [40, 30, 20].
        res.update(40);
        assert_eq!(res.size(), 3);
        let snap3 = res.snapshot();
        assert_eq!(snap3.values(), &[20, 30, 40]);
        assert_eq!(snap3.min(), 20);
        assert_eq!(snap3.max(), 40);
        assert_eq!(snap3.mean(), 30.0);
        assert_eq!(snap3.median(), 30.0);
        assert_eq!(snap3.p75(), 40.0);
        assert_eq!(snap3.p99(), 40.0);

        res.reset();
        assert_eq!(res.size(), 0);
        assert!(res.snapshot().is_empty());

        // Zero-capacity reservoir does not panic.
        let zero = ResettableSlidingWindowReservoir::new(0);
        zero.update(123);
        assert_eq!(zero.size(), 0);
        assert!(zero.snapshot().is_empty());
    }

    #[test]
    fn histogram_and_timer_behavior() {
        let hist = CelebornHistogram::with_window_size(4);
        for v in [100, 200, 300, 400, 500] {
            hist.update(v);
        }
        assert_eq!(hist.count(), 5);
        // Sliding window of 4 retains the 4 most recent values [500, 200, 300, 400].
        let snap = hist.snapshot();
        assert_eq!(snap.values(), &[200, 300, 400, 500]);

        let timer = CelebornTimer::with_window_size(4);
        timer.update(Duration::from_millis(10));
        timer.update(Duration::from_millis(20));
        timer.update_nanos(-5); // ignored
        assert_eq!(timer.count(), 2);
        let tsnap = timer.snapshot();
        assert_eq!(tsnap.min(), 10_000_000);
        assert_eq!(tsnap.max(), 20_000_000);
        timer.reset_reservoir();
        assert_eq!(timer.count(), 2);
        assert!(timer.snapshot().is_empty());
    }

    #[test]
    fn normalize_key_and_report_nanos_as_millis() {
        assert_eq!(
            normalize_key("ActiveConnectionCount"),
            "metrics_ActiveConnectionCount_"
        );
        assert_eq!(normalize_key("foo.bar-baz/1"), "metrics_foo_bar_baz_1_");

        assert_eq!(report_nanos_as_millis(0.0), 0.0);
        assert_eq!(report_nanos_as_millis(1_234_567.0), 1.23);
        assert_eq!(report_nanos_as_millis(1_235_000.0), 1.24);
        assert_eq!(report_nanos_as_millis(12_000_000.0), 12.0);
        assert_eq!(report_nanos_as_millis(f64::NAN), 0.0);
    }

    #[test]
    fn abstract_source_labels_and_prometheus_formatting() {
        let conf = test_conf();
        conf.set("celeborn.metrics.extraLabels", "env=prod,cluster=c1")
            .unwrap();
        let source = AbstractSource::new(&conf, Role::WORKER, "worker");

        let expected_instance = format!("{}:9096", conf.local_host_name());
        assert_eq!(
            source.static_labels().get("role").map(String::as_str),
            Some("Worker")
        );
        assert_eq!(
            source.static_labels().get("instance").map(String::as_str),
            Some(expected_instance.as_str())
        );
        assert_eq!(
            source.static_labels().get("env").map(String::as_str),
            Some("prod")
        );
        assert_eq!(
            source.static_labels().get("cluster").map(String::as_str),
            Some("c1")
        );

        // Counter with and without labels.
        source.add_counter("ActiveConnectionCount");
        source.inc_counter("ActiveConnectionCount", 5);
        source.inc_counter("ActiveConnectionCount", -2);
        assert_eq!(source.get_counter_count("ActiveConnectionCount"), Some(3));

        let mut app_labels = Labels::new();
        app_labels.insert("applicationId".to_string(), "app-42".to_string());
        source.add_counter_with_labels("ActiveConnectionCount", app_labels.clone());
        source.inc_counter_with_labels("ActiveConnectionCount", 7, &app_labels);

        // Gauge.
        source.add_gauge("ActiveSlotsCount", || 12i64);
        assert!(source.gauge_exists("ActiveSlotsCount", &Labels::new()));

        // Histogram.
        source.add_histogram("PartitionFileSizeBytes");
        source.update_histogram("PartitionFileSizeBytes", 1024);
        source.update_histogram("PartitionFileSizeBytes", 2048);

        // Meter.
        source.add_meter("CustomMeter", || 99i64);

        // Timer (via update_timer auto-registration & start/stop).
        source.update_timer("CommitFilesTime", 15_500_000);
        source.add_timer("OpenStreamTime");
        let val = source.sample("OpenStreamTime", "req-1", || 42usize);
        assert_eq!(val, 42);

        let prom = source.get_metrics();
        assert!(prom.contains("# HELP metrics_ActiveConnectionCount_Count\n"));
        assert!(prom.contains("# TYPE metrics_ActiveConnectionCount_Count counter\n"));
        assert!(prom.contains(r#"applicationId="app-42""#));
        assert!(prom.contains("# TYPE metrics_ActiveSlotsCount_Value gauge\n"));
        assert!(prom.contains("metrics_ActiveSlotsCount_Value{"));
        assert!(prom.contains("} 12 "));
        assert!(prom.contains("# TYPE metrics_PartitionFileSizeBytes_Count counter\n"));
        assert!(prom.contains("# TYPE metrics_PartitionFileSizeBytes_Max gauge\n"));
        assert!(prom.contains("# TYPE metrics_PartitionFileSizeBytes_999thPercentile gauge\n"));
        assert!(prom.contains("# TYPE metrics_CustomMeter_OneMinuteRate gauge\n"));
        assert!(prom.contains("# TYPE metrics_CommitFilesTime_Count counter\n"));
        assert!(prom.contains("# TYPE metrics_CommitFilesTime_Max gauge\n"));
        assert!(prom.contains("metrics_CommitFilesTime_Max{"));
        assert!(prom.contains("} 15.5 "));

        // After get_metrics(), timer reservoirs are reset while counts remain.
        let commit_timer = source.get_timer("CommitFilesTime", &Labels::new()).unwrap();
        assert_eq!(commit_timer.timer.count(), 1);
        assert!(commit_timer.timer.snapshot().is_empty());

        // Removal & destroy.
        source.remove_gauge("ActiveSlotsCount");
        assert!(!source.gauge_exists("ActiveSlotsCount", &Labels::new()));
        source.destroy();
        assert!(source.counters().is_empty());
        assert!(source.gauges().is_empty());
        assert!(source.timers().is_empty());
    }

    #[test]
    fn abstract_source_timer_window_flushes_to_timer_metrics_queue() {
        let conf = test_conf();
        conf.set("celeborn.metrics.timer.slidingWindow.size", "2")
            .unwrap();
        let source = AbstractSource::new(&conf, Role::WORKER, "worker");
        source.add_timer("PrimaryPushDataTime");

        source.start_timer("PrimaryPushDataTime", "k1");
        source.stop_timer("PrimaryPushDataTime", "k1");
        assert!(source.get_and_clear_timer_metrics().is_empty());

        source.start_timer("PrimaryPushDataTime", "k2");
        source.stop_timer("PrimaryPushDataTime", "k2");
        let queued = source.get_and_clear_timer_metrics();
        assert_eq!(queued.len(), 1);
        assert!(queued[0].contains("metrics_PrimaryPushDataTime_Count"));
        // Queue was cleared.
        assert!(source.get_and_clear_timer_metrics().is_empty());
    }

    #[test]
    fn abstract_source_sampling_rate_zero_skips_timers() {
        let conf = test_conf();
        conf.set("celeborn.metrics.sample.rate", "0.0").unwrap();
        let source = AbstractSource::new(&conf, Role::WORKER, "worker");
        source.add_timer("SampledTimer");

        let res = source.sample("SampledTimer", "k1", || 7);
        assert_eq!(res, 7);
        let timer = source.get_timer("SampledTimer", &Labels::new()).unwrap();
        assert_eq!(timer.timer.count(), 0);
    }

    #[test]
    fn abstract_source_capacity_limits_output() {
        let conf = test_conf();
        conf.set("celeborn.metrics.capacity", "1").unwrap();
        let source = AbstractSource::new(&conf, Role::WORKER, "worker");
        source.add_counter("CounterA");
        source.add_counter("CounterB");

        let prom = source.get_metrics();
        let help_lines = prom.lines().filter(|l| l.starts_with("# HELP ")).count();
        assert_eq!(help_lines, 1);
    }

    #[test]
    fn metric_registry_nested_prefix_snapshot_and_removal() {
        let root = MetricRegistry::new();
        let child = Arc::new(MetricRegistry::new());
        let c = child.counter("ActiveConnectionCount");
        c.inc_by(4);
        root.register_registry("worker", Arc::clone(&child))
            .unwrap();

        let counters = root.counters();
        assert_eq!(
            counters
                .get("worker.ActiveConnectionCount")
                .unwrap()
                .count(),
            4
        );

        root.remove_matching(|name| name.starts_with("worker"));
        assert!(root.counters().is_empty());
    }

    #[test]
    fn abstract_source_roles_and_unwind_safe_sampling() {
        let conf = CelebornConf::new();
        conf.set("celeborn.master.http.port", "19098").unwrap();
        let master = AbstractSource::new(&conf, Role::MASTER, "master");
        assert_eq!(
            master.static_labels().get("role").map(String::as_str),
            Some("Master")
        );
        assert_eq!(
            master.static_labels().get("instance").map(String::as_str),
            Some(format!("{}:19098", conf.local_host_name()).as_str())
        );

        let client = AbstractSource::new(&conf, Role::CLIENT, "client");
        assert_eq!(
            client.static_labels().get("role").map(String::as_str),
            Some("Client")
        );
        assert!(!client.static_labels().contains_key("instance"));

        // Verify sample stops timer even when closure panics.
        client.add_timer("PanicTimer");
        let panicked = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            client.sample("PanicTimer", "k-panic", || -> () {
                panic!("boom");
            });
        }));
        assert!(panicked.is_err());
        let t = client.get_timer("PanicTimer", &Labels::new()).unwrap();
        assert_eq!(t.timer.count(), 1);
    }

    #[test]
    fn snapshot_uniform_percentiles_and_std_dev() {
        let snap = Snapshot::new(vec![5, 1, 4, 2, 3]);
        assert_eq!(snap.min(), 1);
        assert_eq!(snap.max(), 5);
        assert_eq!(snap.mean(), 3.0);
        assert_eq!(snap.median(), 3.0);
        assert_eq!(snap.p75(), 4.5);
        assert_eq!(snap.p99(), 5.0);
        // Sample std_dev of [1, 2, 3, 4, 5] is sqrt(10 / 4) = sqrt(2.5)
        assert!((snap.std_dev() - 2.5_f64.sqrt()).abs() < 1e-12);
    }

    #[tokio::test]
    async fn abstract_source_cleaner_starts_and_stops_cleanly() {
        let conf = test_conf();
        let source = AbstractSource::new(&conf, Role::WORKER, "worker");
        source.add_timer("AsyncTimer");
        source.start_cleaner();
        // Starting twice is idempotent.
        source.start_cleaner();
        source.clear_old_timer_values();
        source.destroy();
    }

    #[test]
    fn default_source_sample_is_unwind_safe_and_delegates_to_abstract_source() {
        use std::sync::atomic::AtomicUsize;

        struct CustomSource {
            registry: Arc<MetricRegistry>,
            starts: AtomicUsize,
            stops: AtomicUsize,
        }

        impl Source for CustomSource {
            fn source_name(&self) -> &str {
                "custom"
            }

            fn metric_registry(&self) -> &Arc<MetricRegistry> {
                &self.registry
            }

            fn start_timer(&self, _metrics_name: &str, _key: &str) {
                self.starts.fetch_add(1, Ordering::SeqCst);
            }

            fn stop_timer(&self, _metrics_name: &str, _key: &str) {
                self.stops.fetch_add(1, Ordering::SeqCst);
            }

            fn inc_counter(&self, _metrics_name: &str, _inc_v: i64) {}

            fn get_metrics(&self) -> String {
                String::new()
            }

            fn destroy(&self) {}
        }

        let custom = CustomSource {
            registry: Arc::new(MetricRegistry::new()),
            starts: AtomicUsize::new(0),
            stops: AtomicUsize::new(0),
        };
        assert_eq!(custom.sample("t", "k1", || 99), 99);
        assert_eq!(custom.starts.load(Ordering::SeqCst), 1);
        assert_eq!(custom.stops.load(Ordering::SeqCst), 1);

        let panicked = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            custom.sample("t", "k-panic", || -> () {
                panic!("unwind test");
            });
        }));
        assert!(panicked.is_err());
        assert_eq!(custom.starts.load(Ordering::SeqCst), 2);
        assert_eq!(custom.stops.load(Ordering::SeqCst), 2);

        // A wrapper that exposes as_abstract_source() without overriding sample
        // should still delegate to AbstractSource::sample (avoiding unconditional stop_timer).
        struct DelegatingWrapper(AbstractSource);
        impl Source for DelegatingWrapper {
            fn source_name(&self) -> &str {
                self.0.source_name()
            }
            fn metric_registry(&self) -> &Arc<MetricRegistry> {
                self.0.metric_registry()
            }
            fn start_timer(&self, metrics_name: &str, key: &str) {
                self.0.start_timer(metrics_name, key);
            }
            fn stop_timer(&self, metrics_name: &str, key: &str) {
                self.0.stop_timer(metrics_name, key);
            }
            fn inc_counter(&self, metrics_name: &str, inc_v: i64) {
                self.0.inc_counter(metrics_name, inc_v);
            }
            fn get_metrics(&self) -> String {
                self.0.get_metrics()
            }
            fn destroy(&self) {
                self.0.destroy();
            }
            fn as_abstract_source(&self) -> Option<&AbstractSource> {
                Some(&self.0)
            }
        }

        let conf = test_conf();
        conf.set("celeborn.metrics.sample.rate", "0.0").unwrap();
        let wrapper = DelegatingWrapper(AbstractSource::new(&conf, Role::WORKER, "worker"));
        wrapper.0.add_timer("SharedTimer");
        wrapper
            .0
            .do_start_timer("SharedTimer", "shared-key", &Labels::new());

        let result = wrapper.sample("SharedTimer", "shared-key", || 123);
        assert_eq!(result, 123);
        // Unsampled call must NOT stop the pre-existing in-flight timer for "shared-key".
        assert_eq!(
            wrapper
                .0
                .get_timer("SharedTimer", &Labels::new())
                .unwrap()
                .timer
                .count(),
            0
        );
        // Explicitly stopping the pre-existing timer now records count == 1.
        wrapper
            .0
            .do_stop_timer("SharedTimer", "shared-key", &Labels::new());
        assert_eq!(
            wrapper
                .0
                .get_timer("SharedTimer", &Labels::new())
                .unwrap()
                .timer
                .count(),
            1
        );
    }
}
