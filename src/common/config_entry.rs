//! Typed configuration entry descriptors, units, parsers, providers, and variable substitution.
//!
//! Mirrors Apache Celeborn 0.7.0 configuration primitives:
//! - `ByteUnit` and `JavaUtils` duration/byte parsers (`timeStringAs`, `byteStringAs`)
//! - `internal.config.ConfigProvider` (`EnvProvider`, `SystemProvider`, `MapProvider`,
//!   `CelebornConfigProvider`) and `network.util.ConfigProvider` (`NetworkConfigProvider`)
//! - `ConfigReader` with `${prefix:var}` variable substitution and circular-reference detection
//! - `ConfigBuilder`, `TypedConfigBuilder`, and `ConfigEntry` (defaults, default functions,
//!   default strings with substitution, optional entries, fallback entries, prepended keys,
//!   alternative keys with value translation, transforms, and validators).

use std::any::TypeId;
use std::collections::{HashMap, HashSet};
use std::fmt;
use std::sync::Arc;
use std::time::Duration;

use dashmap::DashMap;
use regex::Regex;
use std::sync::LazyLock;

use crate::common::error::{CelebornError, Result};

/// Sentinel string returned by [`ConfigEntry::default_value_string`] for optional entries.
pub const UNDEFINED: &str = "<undefined>";

// ---------------------------------------------------------------------------
// ByteUnit
// ---------------------------------------------------------------------------

/// Binary byte size units matching `org.apache.celeborn.common.network.util.ByteUnit`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum ByteUnit {
    Byte,
    KiB,
    MiB,
    GiB,
    TiB,
    PiB,
}

impl ByteUnit {
    /// Returns the unit multiplier in bytes (powers of 1024).
    #[inline]
    pub const fn multiplier(self) -> i64 {
        match self {
            Self::Byte => 1,
            Self::KiB => 1_i64 << 10,
            Self::MiB => 1_i64 << 20,
            Self::GiB => 1_i64 << 30,
            Self::TiB => 1_i64 << 40,
            Self::PiB => 1_i64 << 50,
        }
    }

    /// Returns the Java enum name (`"BYTE"`, `"KiB"`, `"MiB"`, `"GiB"`, `"TiB"`, `"PiB"`).
    #[inline]
    pub const fn name(self) -> &'static str {
        match self {
            Self::Byte => "BYTE",
            Self::KiB => "KiB",
            Self::MiB => "MiB",
            Self::GiB => "GiB",
            Self::TiB => "TiB",
            Self::PiB => "PiB",
        }
    }

    /// Interprets `d` expressed in `unit` as this `ByteUnit`.
    #[inline]
    pub fn convert_from(self, d: i64, unit: ByteUnit) -> Result<i64> {
        unit.convert_to(d, self)
    }

    /// Converts `d` expressed in `self` to `unit`, checking for 64-bit signed overflow.
    pub fn convert_to(self, d: i64, unit: ByteUnit) -> Result<i64> {
        let src = self.multiplier();
        let dst = unit.multiplier();
        if src > dst {
            let ratio = src / dst;
            d.checked_mul(ratio).ok_or_else(|| {
                CelebornError::invalid_config(format!(
                    "Conversion of {d} exceeds i64::MAX in {}. Try a larger unit (e.g. MiB instead of KiB)",
                    self.name()
                ))
            })
        } else {
            Ok(d / (dst / src))
        }
    }

    /// Converts a non-negative count `d` in this unit to bytes, matching `ByteUnit.toBytes`.
    pub fn to_bytes(self, d: i64) -> Result<i64> {
        if d < 0 {
            return Err(CelebornError::invalid_config(format!(
                "Negative size value. Size must be positive: {d}"
            )));
        }
        d.checked_mul(self.multiplier()).ok_or_else(|| {
            CelebornError::invalid_config(format!(
                "Conversion of {d} exceeds i64::MAX in {}.",
                self.name()
            ))
        })
    }

    /// Converts `d` in this unit to KiB.
    #[inline]
    pub fn to_kib(self, d: i64) -> Result<i64> {
        self.convert_to(d, Self::KiB)
    }

    /// Converts `d` in this unit to MiB.
    #[inline]
    pub fn to_mib(self, d: i64) -> Result<i64> {
        self.convert_to(d, Self::MiB)
    }

    /// Converts `d` in this unit to GiB.
    #[inline]
    pub fn to_gib(self, d: i64) -> Result<i64> {
        self.convert_to(d, Self::GiB)
    }

    /// Converts `d` in this unit to TiB.
    #[inline]
    pub fn to_tib(self, d: i64) -> Result<i64> {
        self.convert_to(d, Self::TiB)
    }

    /// Converts `d` in this unit to PiB.
    #[inline]
    pub fn to_pib(self, d: i64) -> Result<i64> {
        self.convert_to(d, Self::PiB)
    }
}

impl fmt::Display for ByteUnit {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.name())
    }
}

// ---------------------------------------------------------------------------
// TimeUnit
// ---------------------------------------------------------------------------

/// Time granularity units matching `java.util.concurrent.TimeUnit`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum TimeUnit {
    Nanoseconds,
    Microseconds,
    Milliseconds,
    Seconds,
    Minutes,
    Hours,
    Days,
}

impl TimeUnit {
    /// Returns the number of nanoseconds in one tick of this unit.
    #[inline]
    pub const fn nanos_per_unit(self) -> i64 {
        match self {
            Self::Nanoseconds => 1,
            Self::Microseconds => 1_000,
            Self::Milliseconds => 1_000_000,
            Self::Seconds => 1_000_000_000,
            Self::Minutes => 60 * 1_000_000_000,
            Self::Hours => 3_600 * 1_000_000_000,
            Self::Days => 86_400 * 1_000_000_000,
        }
    }

    /// Converts `source_duration` expressed in `source_unit` into `self`,
    /// saturating on overflow and truncating toward zero on coarsening (matching Java `TimeUnit.convert`).
    pub fn convert(self, source_duration: i64, source_unit: TimeUnit) -> i64 {
        let src_ns = source_unit.nanos_per_unit();
        let dst_ns = self.nanos_per_unit();
        if src_ns == dst_ns {
            source_duration
        } else if src_ns > dst_ns {
            let ratio = (src_ns / dst_ns) as i128;
            let scaled = (source_duration as i128).saturating_mul(ratio);
            scaled.clamp(i64::MIN as i128, i64::MAX as i128) as i64
        } else {
            let ratio = dst_ns / src_ns;
            source_duration / ratio
        }
    }

    /// Converts a non-negative `value` in this unit into a [`std::time::Duration`].
    pub fn to_duration(self, value: i64) -> Option<Duration> {
        if value < 0 {
            return None;
        }
        let v = value as u64;
        match self {
            Self::Nanoseconds => Some(Duration::from_nanos(v)),
            Self::Microseconds => Some(Duration::from_micros(v)),
            Self::Milliseconds => Some(Duration::from_millis(v)),
            Self::Seconds => Some(Duration::from_secs(v)),
            Self::Minutes => v.checked_mul(60).map(Duration::from_secs),
            Self::Hours => v.checked_mul(3_600).map(Duration::from_secs),
            Self::Days => v.checked_mul(86_400).map(Duration::from_secs),
        }
    }
}

// ---------------------------------------------------------------------------
// Parsing & formatting helpers (JavaUtils / ConfigHelpers / Utils)
// ---------------------------------------------------------------------------

static TIME_STRING_RE: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"^(-?[0-9]+)([a-z]+)?$").expect("valid time regex"));
static BYTE_STRING_RE: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"^([0-9]+)([a-z]+)?$").expect("valid byte regex"));
static BYTE_STRING_FRACTION_RE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"^([0-9]+\.[0-9]+)([a-z]+)?$").expect("valid byte fraction regex")
});

fn lookup_time_suffix(suffix: &str) -> Option<TimeUnit> {
    match suffix {
        "us" => Some(TimeUnit::Microseconds),
        "ms" => Some(TimeUnit::Milliseconds),
        "s" => Some(TimeUnit::Seconds),
        "m" | "min" => Some(TimeUnit::Minutes),
        "h" => Some(TimeUnit::Hours),
        "d" => Some(TimeUnit::Days),
        _ => None,
    }
}

fn lookup_byte_suffix(suffix: &str) -> Option<ByteUnit> {
    match suffix {
        "b" => Some(ByteUnit::Byte),
        "k" | "kb" | "kib" | "ki" => Some(ByteUnit::KiB),
        "m" | "mb" | "mib" | "mi" => Some(ByteUnit::MiB),
        "g" | "gb" | "gib" | "gi" => Some(ByteUnit::GiB),
        "t" | "tb" | "tib" | "ti" => Some(ByteUnit::TiB),
        "p" | "pb" | "pib" | "pi" => Some(ByteUnit::PiB),
        _ => None,
    }
}

const TIME_ERROR_HINT: &str = "Time must be specified as seconds (s), \
    milliseconds (ms), microseconds (us), minutes (m or min), hour (h), or day (d). \
    E.g. 50s, 100ms, or 250us.";

const BYTE_ERROR_HINT: &str = "Size must be specified as bytes (b), \
    kibibytes (k), mebibytes (m), gibibytes (g), tebibytes (t), or pebibytes(p). \
    E.g. 50b, 100k, or 250m.";

/// Parses a duration string (e.g. `"50s"`, `"100ms"`, `"250us"`, `"2m"`, `"1h"`, `"7d"`) into
/// `unit`. When no suffix is present, `unit` is assumed. Matches `JavaUtils.timeStringAs`.
pub fn parse_time_string_as(input: &str, unit: TimeUnit) -> Result<i64> {
    let lower = input.trim().to_ascii_lowercase();
    let Some(caps) = TIME_STRING_RE.captures(&lower) else {
        return Err(CelebornError::invalid_config(format!(
            "{TIME_ERROR_HINT}\nFailed to parse time string: {input}"
        )));
    };
    let val: i64 = caps[1].parse().map_err(|e| {
        CelebornError::invalid_config(format!(
            "{TIME_ERROR_HINT}\nFailed to parse time value '{input}': {e}"
        ))
    })?;
    let source_unit = match caps.get(2).map(|m| m.as_str()) {
        Some(suffix) => lookup_time_suffix(suffix).ok_or_else(|| {
            CelebornError::invalid_config(format!(
                "{TIME_ERROR_HINT}\nInvalid suffix: \"{suffix}\""
            ))
        })?,
        None => unit,
    };
    Ok(unit.convert(val, source_unit))
}

/// Parses a duration string to milliseconds (unqualified values assumed ms).
#[inline]
pub fn parse_time_string_as_ms(input: &str) -> Result<i64> {
    parse_time_string_as(input, TimeUnit::Milliseconds)
}

/// Parses a duration string to seconds (unqualified values assumed seconds).
#[inline]
pub fn parse_time_string_as_sec(input: &str) -> Result<i64> {
    parse_time_string_as(input, TimeUnit::Seconds)
}

/// Parses a non-negative duration string into a [`std::time::Duration`].
pub fn parse_duration(input: &str, default_unit: TimeUnit) -> Result<Duration> {
    let raw = parse_time_string_as(input, default_unit)?;
    default_unit.to_duration(raw).ok_or_else(|| {
        CelebornError::invalid_config(format!(
            "Duration must be non-negative and within Duration range, got '{input}'"
        ))
    })
}

/// Formats a time value as milliseconds with `"ms"` suffix (`ConfigHelpers.timeToString`).
#[inline]
pub fn time_to_string(v: i64, unit: TimeUnit) -> String {
    format!("{}ms", TimeUnit::Milliseconds.convert(v, unit))
}

/// Parses a non-negative byte string (e.g. `"50b"`, `"100k"`, `"250mb"`, `"4g"`) into `unit`.
/// Matches `JavaUtils.byteStringAs`.
pub fn parse_byte_string_as(input: &str, unit: ByteUnit) -> Result<i64> {
    let lower = input.trim().to_ascii_lowercase();
    if let Some(caps) = BYTE_STRING_RE.captures(&lower) {
        let val: i64 = caps[1].parse().map_err(|e| {
            CelebornError::invalid_config(format!(
                "{BYTE_ERROR_HINT}\nFailed to parse byte value '{input}': {e}"
            ))
        })?;
        let source_unit = match caps.get(2).map(|m| m.as_str()) {
            Some(suffix) => lookup_byte_suffix(suffix).ok_or_else(|| {
                CelebornError::invalid_config(format!(
                    "{BYTE_ERROR_HINT}\nInvalid suffix: \"{suffix}\""
                ))
            })?,
            None => unit,
        };
        unit.convert_from(val, source_unit)
    } else if let Some(caps) = BYTE_STRING_FRACTION_RE.captures(&lower) {
        Err(CelebornError::invalid_config(format!(
            "{BYTE_ERROR_HINT}\nFractional values are not supported. Input was: {}",
            &caps[1]
        )))
    } else {
        Err(CelebornError::invalid_config(format!(
            "{BYTE_ERROR_HINT}\nFailed to parse byte string: {input}"
        )))
    }
}

/// Parses a possibly-negative byte string (e.g. `"-1"`, `"64m"`) into `unit`.
/// Matches `ConfigHelpers.byteFromString`.
pub fn parse_signed_byte_string_as(input: &str, unit: ByteUnit) -> Result<i64> {
    let trimmed = input.trim();
    if let Some(rest) = trimmed.strip_prefix('-') {
        let magnitude = parse_byte_string_as(rest, unit)?;
        magnitude
            .checked_neg()
            .ok_or_else(|| CelebornError::invalid_config(format!("Byte value overflow: {input}")))
    } else {
        parse_byte_string_as(trimmed, unit)
    }
}

/// Parses a byte string into bytes (`JavaUtils.byteStringAsBytes`).
#[inline]
pub fn parse_byte_string_as_bytes(input: &str) -> Result<i64> {
    parse_byte_string_as(input, ByteUnit::Byte)
}

/// Parses a byte string into KiB (`JavaUtils.byteStringAsKb`).
#[inline]
pub fn parse_byte_string_as_kb(input: &str) -> Result<i64> {
    parse_byte_string_as(input, ByteUnit::KiB)
}

/// Parses a byte string into MiB (`JavaUtils.byteStringAsMb`).
#[inline]
pub fn parse_byte_string_as_mb(input: &str) -> Result<i64> {
    parse_byte_string_as(input, ByteUnit::MiB)
}

/// Parses a byte string into GiB (`JavaUtils.byteStringAsGb`).
#[inline]
pub fn parse_byte_string_as_gb(input: &str) -> Result<i64> {
    parse_byte_string_as(input, ByteUnit::GiB)
}

/// Formats a byte quantity with `"b"` suffix (`ConfigHelpers.byteToString`).
#[inline]
pub fn byte_to_string(v: i64, unit: ByteUnit) -> String {
    let bytes = unit.convert_to(v, ByteUnit::Byte).unwrap_or(v);
    format!("{bytes}b")
}

/// Splits a comma-separated string, trimming elements and dropping empty items (`Utils.stringToSeq`).
pub fn string_to_seq(input: &str) -> Vec<String> {
    input
        .split(',')
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(ToString::to_string)
        .collect()
}

/// Parses a strict boolean (`"true"` / `"false"`, case-insensitive, matching Scala `String.toBoolean`).
pub fn parse_bool(input: &str, key: &str) -> Result<bool> {
    let trimmed = input.trim();
    if trimmed.eq_ignore_ascii_case("true") {
        Ok(true)
    } else if trimmed.eq_ignore_ascii_case("false") {
        Ok(false)
    } else {
        Err(CelebornError::invalid_config(format!(
            "{key} should be boolean, but was {input}"
        )))
    }
}

/// Parses a number with Celeborn's standard error message (`ConfigHelpers.toNumber`).
pub fn parse_number<T>(input: &str, key: &str, config_type: &str) -> Result<T>
where
    T: std::str::FromStr,
{
    input.trim().parse::<T>().map_err(|_| {
        CelebornError::invalid_config(format!("{key} should be {config_type}, but was {input}"))
    })
}

/// Compiles a regular expression with Celeborn's standard error message (`ConfigHelpers.regexFromString`).
pub fn parse_regex(input: &str, key: &str) -> Result<Regex> {
    Regex::new(input).map_err(|e| {
        CelebornError::invalid_config(format!("{key} should be a regex, but was {input}: {e}"))
    })
}

// ---------------------------------------------------------------------------
// ConfigProvider (internal & network)
// ---------------------------------------------------------------------------

/// A source of raw configuration string values, matching
/// `org.apache.celeborn.common.internal.config.ConfigProvider`.
pub trait ConfigProvider: Send + Sync {
    fn get(&self, key: &str) -> Option<String>;
}

/// Callback type for environment variable lookups in [`EnvProvider`].
pub type EnvLookup = Arc<dyn Fn(&str) -> Option<String> + Send + Sync>;

/// Provider backed by process environment variables (or an injected lookup closure for testing).
pub struct EnvProvider {
    lookup: Option<EnvLookup>,
}

impl EnvProvider {
    /// Creates an `EnvProvider` reading from `std::env::var`.
    pub fn new() -> Self {
        Self { lookup: None }
    }

    /// Creates an `EnvProvider` backed by a custom lookup function.
    pub fn with_lookup<F>(lookup: F) -> Self
    where
        F: Fn(&str) -> Option<String> + Send + Sync + 'static,
    {
        Self {
            lookup: Some(Arc::new(lookup)),
        }
    }
}

impl Default for EnvProvider {
    fn default() -> Self {
        Self::new()
    }
}

impl ConfigProvider for EnvProvider {
    fn get(&self, key: &str) -> Option<String> {
        match &self.lookup {
            Some(f) => f(key),
            None => std::env::var(key).ok(),
        }
    }
}

/// Provider for `system:` property references, matching `SystemProvider`.
#[derive(Debug, Default, Clone)]
pub struct SystemProvider {
    props: HashMap<String, String>,
}

impl SystemProvider {
    /// Creates an empty `SystemProvider`.
    pub fn new() -> Self {
        Self::default()
    }

    /// Creates a `SystemProvider` populated with the given properties map.
    pub fn from_map(props: HashMap<String, String>) -> Self {
        Self { props }
    }
}

impl ConfigProvider for SystemProvider {
    fn get(&self, key: &str) -> Option<String> {
        self.props.get(key).cloned()
    }
}

/// Provider backed by an immutable `HashMap<String, String>`, matching `MapProvider`.
#[derive(Debug, Default, Clone)]
pub struct MapProvider {
    values: HashMap<String, String>,
}

impl MapProvider {
    pub fn new(values: HashMap<String, String>) -> Self {
        Self { values }
    }
}

impl ConfigProvider for MapProvider {
    fn get(&self, key: &str) -> Option<String> {
        self.values.get(key).cloned()
    }
}

/// Provider backed by a live concurrent `Arc<DashMap<String, String>>`.
#[derive(Debug, Clone)]
pub struct SharedMapProvider {
    values: Arc<DashMap<String, String>>,
}

impl SharedMapProvider {
    pub fn new(values: Arc<DashMap<String, String>>) -> Self {
        Self { values }
    }
}

impl ConfigProvider for SharedMapProvider {
    fn get(&self, key: &str) -> Option<String> {
        self.values.get(key).map(|v| v.value().clone())
    }
}

/// Callback type used by [`CelebornConfigProvider`] to resolve deprecated/alternative keys.
pub type DeprecatedLookup =
    Arc<dyn Fn(&str, &dyn Fn(&str) -> Option<String>) -> Option<String> + Send + Sync>;

/// A `ConfigProvider` that only resolves keys starting with `"celeborn."`,
/// matching `org.apache.celeborn.common.internal.config.CelebornConfigProvider`.
pub struct CelebornConfigProvider {
    inner: Arc<dyn ConfigProvider>,
    deprecated_lookup: Option<DeprecatedLookup>,
}

impl CelebornConfigProvider {
    /// Wraps any [`ConfigProvider`] to expose only `"celeborn.*"` keys.
    pub fn new(inner: Arc<dyn ConfigProvider>) -> Self {
        Self {
            inner,
            deprecated_lookup: None,
        }
    }

    /// Wraps a [`ConfigProvider`] with a deprecated/alternative key fallback resolver.
    pub fn with_deprecated_lookup(
        inner: Arc<dyn ConfigProvider>,
        deprecated_lookup: DeprecatedLookup,
    ) -> Self {
        Self {
            inner,
            deprecated_lookup: Some(deprecated_lookup),
        }
    }
}

impl ConfigProvider for CelebornConfigProvider {
    fn get(&self, key: &str) -> Option<String> {
        if !key.starts_with("celeborn.") {
            return None;
        }
        if let Some(val) = self.inner.get(key) {
            return Some(val);
        }
        if let Some(ref lookup) = self.deprecated_lookup {
            let getter = |k: &str| self.inner.get(k);
            return lookup(key, &getter);
        }
        None
    }
}

/// Transport/network configuration provider mirroring
/// `org.apache.celeborn.common.network.util.ConfigProvider`.
pub trait NetworkConfigProvider: Send + Sync {
    /// Obtains the value of `name`, or returns [`CelebornError::InvalidConfig`] if absent.
    fn get(&self, name: &str) -> Result<String>;

    /// Returns all key-value pairs in this provider.
    fn get_all(&self) -> Vec<(String, String)>;

    /// Obtains `name` or returns `default_value` if absent.
    fn get_or(&self, name: &str, default_value: &str) -> String {
        self.get(name).unwrap_or_else(|_| default_value.to_string())
    }

    /// Obtains `name` parsed as `i32`, defaulting to `default_value` when absent.
    fn get_int(&self, name: &str, default_value: i32) -> Result<i32> {
        match self.get(name) {
            Ok(v) => parse_number(&v, name, "int"),
            Err(_) => Ok(default_value),
        }
    }

    /// Obtains `name` parsed as `i64`, defaulting to `default_value` when absent.
    fn get_long(&self, name: &str, default_value: i64) -> Result<i64> {
        match self.get(name) {
            Ok(v) => parse_number(&v, name, "long"),
            Err(_) => Ok(default_value),
        }
    }

    /// Obtains `name` parsed as `f64`, defaulting to `default_value` when absent.
    fn get_double(&self, name: &str, default_value: f64) -> Result<f64> {
        match self.get(name) {
            Ok(v) => parse_number(&v, name, "double"),
            Err(_) => Ok(default_value),
        }
    }

    /// Obtains `name` parsed using Java's `Boolean.parseBoolean` semantics (`"true"` case-insensitive).
    fn get_bool(&self, name: &str, default_value: bool) -> bool {
        match self.get(name) {
            Ok(v) => v.trim().eq_ignore_ascii_case("true"),
            Err(_) => default_value,
        }
    }
}

/// Simple map-backed [`NetworkConfigProvider`].
#[derive(Debug, Default, Clone)]
pub struct MapNetworkConfigProvider {
    values: HashMap<String, String>,
}

impl MapNetworkConfigProvider {
    pub fn new(values: HashMap<String, String>) -> Self {
        Self { values }
    }
}

impl NetworkConfigProvider for MapNetworkConfigProvider {
    fn get(&self, name: &str) -> Result<String> {
        self.values
            .get(name)
            .cloned()
            .ok_or_else(|| CelebornError::invalid_config(format!("No such config key: {name}")))
    }

    fn get_all(&self) -> Vec<(String, String)> {
        self.values
            .iter()
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect()
    }
}

// ---------------------------------------------------------------------------
// ConfigEntryMeta & ConfigRegistry
// ---------------------------------------------------------------------------

/// Type-erased metadata for a registered [`ConfigEntry`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConfigEntryMeta {
    pub key: String,
    pub default_value_string: Option<String>,
    pub fallback_key: Option<String>,
    pub alternatives: Vec<String>,
    pub doc: String,
    pub is_public: bool,
    pub categories: Vec<String>,
    pub is_dynamic: bool,
    pub version: String,
    pub is_optional: bool,
}

/// Thread-safe registry of known configuration entries, used by [`ConfigReader`] for default
/// value lookup during `${...}` variable substitution and by REST/conf introspection.
#[derive(Debug, Default)]
pub struct ConfigRegistry {
    entries: DashMap<String, ConfigEntryMeta>,
}

impl ConfigRegistry {
    /// Creates a new empty registry.
    pub fn new() -> Self {
        Self {
            entries: DashMap::new(),
        }
    }

    /// Registers a config entry, returning an error if `meta.key` is already registered.
    pub fn register(&self, meta: ConfigEntryMeta) -> Result<()> {
        let key = meta.key.clone();
        if self.entries.contains_key(&key) {
            return Err(CelebornError::invalid_config(format!(
                "Config entry {key} already registered!"
            )));
        }
        self.entries.insert(key, meta);
        Ok(())
    }

    /// Inserts or updates a config entry in the registry.
    pub fn register_or_replace(&self, meta: ConfigEntryMeta) {
        self.entries.insert(meta.key.clone(), meta);
    }

    /// Looks up a config entry's metadata by key.
    pub fn find(&self, key: &str) -> Option<ConfigEntryMeta> {
        self.entries.get(key).map(|e| e.value().clone())
    }

    /// Removes a config entry by key.
    pub fn unregister(&self, key: &str) -> Option<ConfigEntryMeta> {
        self.entries.remove(key).map(|(_, v)| v)
    }

    /// Returns snapshots of all registered entries.
    pub fn all_entries(&self) -> Vec<ConfigEntryMeta> {
        self.entries.iter().map(|e| e.value().clone()).collect()
    }
}

static GLOBAL_CONFIG_REGISTRY: LazyLock<ConfigRegistry> = LazyLock::new(ConfigRegistry::new);

/// Returns the process-wide default [`ConfigRegistry`].
pub fn global_config_registry() -> &'static ConfigRegistry {
    &GLOBAL_CONFIG_REGISTRY
}

/// Registers a [`ConfigEntry`] in the global config registry.
pub fn register_entry<T: Clone + Send + Sync + 'static>(entry: &ConfigEntry<T>) -> Result<()> {
    global_config_registry().register(entry.meta())
}

/// Finds a registered entry's metadata in the global config registry.
pub fn find_entry(key: &str) -> Option<ConfigEntryMeta> {
    global_config_registry().find(key)
}

// ---------------------------------------------------------------------------
// ConfigReader
// ---------------------------------------------------------------------------

static REF_RE: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"\$\{(?:(\w+?):)?(\S+?)\}").expect("valid ref regex"));

/// Reads configuration values from bound [`ConfigProvider`]s and performs `${prefix:name}`
/// variable substitution with circular-reference detection.
///
/// Mirrors `org.apache.celeborn.common.internal.config.ConfigReader`.
pub struct ConfigReader {
    default_provider: Arc<dyn ConfigProvider>,
    bindings: HashMap<Option<String>, Arc<dyn ConfigProvider>>,
    registry: Option<Arc<ConfigRegistry>>,
}

impl ConfigReader {
    /// Creates a `ConfigReader` with default `env` and `system` bindings and the global registry.
    pub fn new(conf: Arc<dyn ConfigProvider>) -> Self {
        let mut bindings: HashMap<Option<String>, Arc<dyn ConfigProvider>> = HashMap::new();
        bindings.insert(None, Arc::clone(&conf));
        bindings.insert(Some("env".to_string()), Arc::new(EnvProvider::new()));
        bindings.insert(Some("system".to_string()), Arc::new(SystemProvider::new()));
        Self {
            default_provider: conf,
            bindings,
            registry: None,
        }
    }

    /// Creates a `ConfigReader` backed by a plain `HashMap<String, String>`.
    pub fn from_map(values: HashMap<String, String>) -> Self {
        Self::new(Arc::new(MapProvider::new(values)))
    }

    /// Attaches a custom [`ConfigRegistry`] for resolving default values of referenced keys.
    pub fn with_registry(mut self, registry: Arc<ConfigRegistry>) -> Self {
        self.registry = Some(registry);
        self
    }

    /// Binds an optional prefix (`None` = default namespace) to a [`ConfigProvider`].
    pub fn bind(&mut self, prefix: Option<String>, provider: Arc<dyn ConfigProvider>) -> &mut Self {
        if prefix.is_none() {
            self.default_provider = Arc::clone(&provider);
        }
        self.bindings.insert(prefix, provider);
        self
    }

    /// Binds a named prefix (e.g. `"env"`, `"system"`, `"custom"`) to a [`ConfigProvider`].
    pub fn bind_prefix(
        &mut self,
        prefix: impl Into<String>,
        provider: Arc<dyn ConfigProvider>,
    ) -> &mut Self {
        self.bind(Some(prefix.into()), provider)
    }

    /// Binds a named prefix to a map of key-value pairs.
    pub fn bind_map(
        &mut self,
        prefix: impl Into<String>,
        values: HashMap<String, String>,
    ) -> &mut Self {
        self.bind_prefix(prefix, Arc::new(MapProvider::new(values)))
    }

    /// Overrides the `"env"` prefix binding.
    pub fn bind_env(&mut self, provider: Arc<dyn ConfigProvider>) -> &mut Self {
        self.bind_prefix("env", provider)
    }

    /// Overrides the `"system"` prefix binding.
    pub fn bind_system(&mut self, provider: Arc<dyn ConfigProvider>) -> &mut Self {
        self.bind_prefix("system", provider)
    }

    /// Reads `key` from the default provider and applies variable substitution.
    pub fn get(&self, key: &str) -> Result<Option<String>> {
        match self.default_provider.get(key) {
            Some(raw) => self.substitute(&raw).map(Some),
            None => Ok(None),
        }
    }

    /// Performs `${prefix:name}` and `${name}` variable substitution on `input`.
    ///
    /// Unresolved references are preserved verbatim; circular references return
    /// [`CelebornError::InvalidConfig`].
    pub fn substitute(&self, input: &str) -> Result<String> {
        let mut used_refs = HashSet::new();
        self.substitute_inner(input, &mut used_refs)
    }

    fn substitute_inner(&self, input: &str, used_refs: &mut HashSet<String>) -> Result<String> {
        let mut result = String::with_capacity(input.len());
        let mut last_end = 0;

        for caps in REF_RE.captures_iter(input) {
            let full_match = caps.get(0).expect("group 0 always exists");
            result.push_str(&input[last_end..full_match.start()]);

            let prefix = caps.get(1).map(|m| m.as_str().to_string());
            let name = &caps[2];
            let ref_key = match &prefix {
                Some(p) => format!("{p}:{name}"),
                None => name.to_string(),
            };

            if used_refs.contains(&ref_key) {
                return Err(CelebornError::invalid_config(format!(
                    "Circular reference in {input}: {ref_key}"
                )));
            }

            let resolved = self
                .bindings
                .get(&prefix)
                .and_then(|provider| self.get_or_default(provider.as_ref(), name));

            match resolved {
                Some(value) => {
                    used_refs.insert(ref_key.clone());
                    let expanded = self.substitute_inner(&value, used_refs)?;
                    used_refs.remove(&ref_key);
                    result.push_str(&expanded);
                }
                None => {
                    result.push_str(full_match.as_str());
                }
            }

            last_end = full_match.end();
        }

        result.push_str(&input[last_end..]);
        Ok(result)
    }

    fn lookup_entry(&self, key: &str) -> Option<ConfigEntryMeta> {
        self.registry
            .as_ref()
            .and_then(|r| r.find(key))
            .or_else(|| global_config_registry().find(key))
    }

    fn get_or_default(&self, provider: &dyn ConfigProvider, key: &str) -> Option<String> {
        let mut seen_fallbacks = HashSet::new();
        self.get_or_default_inner(provider, key, &mut seen_fallbacks)
    }

    fn get_or_default_inner(
        &self,
        provider: &dyn ConfigProvider,
        key: &str,
        seen_fallbacks: &mut HashSet<String>,
    ) -> Option<String> {
        if let Some(v) = provider.get(key) {
            return Some(v);
        }
        let meta = self.lookup_entry(key)?;
        if let Some(ref fallback_key) = meta.fallback_key {
            if seen_fallbacks.insert(fallback_key.clone()) {
                return self.get_or_default_inner(provider, fallback_key, seen_fallbacks);
            }
            return None;
        }
        meta.default_value_string
    }
}

// ---------------------------------------------------------------------------
// ConfigBuilder, TypedConfigBuilder, ConfigEntry
// ---------------------------------------------------------------------------

/// Value parser function for a [`ConfigEntry`].
pub type ValueConverter<T> = Arc<dyn Fn(&str) -> Result<T> + Send + Sync>;

/// Value serializer function for a [`ConfigEntry`].
pub type StringConverter<T> = Arc<dyn Fn(&T) -> String + Send + Sync>;

/// Optional value translator applied when reading a deprecated alternative key.
pub type AlternativeTranslator = Arc<dyn Fn(&str) -> String + Send + Sync>;

/// Callback invoked when a [`ConfigEntry`] is instantiated from a [`ConfigBuilder`].
pub type OnCreateCallback = Arc<dyn Fn(&ConfigEntryMeta) + Send + Sync>;

/// An alternative (usually deprecated) configuration key with an optional value translator.
#[derive(Clone)]
pub struct AlternativeKey {
    pub key: String,
    pub translator: Option<AlternativeTranslator>,
}

impl AlternativeKey {
    /// Creates an alternative key without value translation.
    pub fn new(key: impl Into<String>) -> Self {
        Self {
            key: key.into(),
            translator: None,
        }
    }

    /// Creates an alternative key with a value translator function.
    pub fn with_translator<F>(key: impl Into<String>, translator: F) -> Self
    where
        F: Fn(&str) -> String + Send + Sync + 'static,
    {
        Self {
            key: key.into(),
            translator: Some(Arc::new(translator)),
        }
    }

    /// Translates `value` if a translator is configured, otherwise returns it owned.
    pub fn translate(&self, value: &str) -> String {
        match &self.translator {
            Some(f) => f(value),
            None => value.to_string(),
        }
    }
}

impl fmt::Debug for AlternativeKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AlternativeKey")
            .field("key", &self.key)
            .field("has_translator", &self.translator.is_some())
            .finish()
    }
}

#[derive(Clone)]
enum ConfigEntryKind<T> {
    WithDefault(T),
    WithDefaultFn(Arc<dyn Fn() -> T + Send + Sync>),
    WithDefaultString(String),
    Optional,
    Fallback(Arc<ConfigEntry<T>>),
}

/// Type-safe configuration entry descriptor, matching
/// `org.apache.celeborn.common.internal.config.ConfigEntry`.
#[derive(Clone)]
pub struct ConfigEntry<T> {
    key: String,
    prepended_key: Option<String>,
    prepend_separator: String,
    alternatives: Vec<AlternativeKey>,
    value_converter: ValueConverter<T>,
    string_converter: StringConverter<T>,
    doc: String,
    is_public: bool,
    categories: Vec<String>,
    is_dynamic: bool,
    version: String,
    kind: ConfigEntryKind<T>,
}

/// Type alias matching Scala's `OptionalConfigEntry[T] extends ConfigEntry[Option[T]]`.
pub type OptionalConfigEntry<T> = ConfigEntry<Option<T>>;

impl<T: Clone + Send + Sync + 'static> ConfigEntry<T> {
    /// Primary configuration key.
    #[inline]
    pub fn key(&self) -> &str {
        &self.key
    }

    /// Optional prepended configuration key.
    #[inline]
    pub fn prepended_key(&self) -> Option<&str> {
        self.prepended_key.as_deref()
    }

    /// Separator inserted between the prepended key's value and the primary value.
    #[inline]
    pub fn prepend_separator(&self) -> &str {
        &self.prepend_separator
    }

    /// Alternative (deprecated) configuration keys checked in order if `key` is unset.
    #[inline]
    pub fn alternatives(&self) -> &[AlternativeKey] {
        &self.alternatives
    }

    /// Documentation string for this configuration entry.
    #[inline]
    pub fn doc(&self) -> &str {
        &self.doc
    }

    /// Whether this configuration is public (as opposed to `.internal()`).
    #[inline]
    pub fn is_public(&self) -> bool {
        self.is_public
    }

    /// Configuration categories (e.g. `"worker"`, `"network"`).
    #[inline]
    pub fn categories(&self) -> &[String] {
        &self.categories
    }

    /// Whether this configuration supports dynamic updates.
    #[inline]
    pub fn is_dynamic(&self) -> bool {
        self.is_dynamic
    }

    /// Celeborn version in which this configuration was introduced.
    #[inline]
    pub fn version(&self) -> &str {
        &self.version
    }

    /// Returns the fallback entry if this is a fallback configuration entry.
    pub fn fallback(&self) -> Option<&Arc<ConfigEntry<T>>> {
        match &self.kind {
            ConfigEntryKind::Fallback(fb) => Some(fb),
            _ => None,
        }
    }

    /// Returns `true` if this entry was created via [`TypedConfigBuilder::create_optional`].
    pub fn is_optional(&self) -> bool {
        matches!(self.kind, ConfigEntryKind::Optional)
    }

    /// Parses a raw string value using this entry's converter and validators.
    pub fn parse_value(&self, raw: &str) -> Result<T> {
        (self.value_converter)(raw)
    }

    /// Formats a typed value back into a configuration string.
    pub fn value_to_string(&self, value: &T) -> String {
        (self.string_converter)(value)
    }

    /// Returns the default value if this entry defines a direct default.
    ///
    /// Returns `None` for optional and fallback entries (matching Scala `ConfigEntry.defaultValue`).
    pub fn default_value(&self) -> Option<T> {
        match &self.kind {
            ConfigEntryKind::WithDefault(v) => Some(v.clone()),
            ConfigEntryKind::WithDefaultFn(f) => Some(f()),
            ConfigEntryKind::WithDefaultString(s) => (self.value_converter)(s).ok(),
            ConfigEntryKind::Optional | ConfigEntryKind::Fallback(_) => None,
        }
    }

    /// Returns the human-readable default value string (`"<undefined>"` for optional entries,
    /// `"<value of key>"` for fallback entries).
    pub fn default_value_string(&self) -> String {
        match &self.kind {
            ConfigEntryKind::WithDefault(v) => (self.string_converter)(v),
            ConfigEntryKind::WithDefaultFn(f) => (self.string_converter)(&f()),
            ConfigEntryKind::WithDefaultString(s) => s.clone(),
            ConfigEntryKind::Optional => UNDEFINED.to_string(),
            ConfigEntryKind::Fallback(fb) => format!("<value of {}>", fb.key()),
        }
    }

    /// Returns type-erased metadata suitable for registration in a [`ConfigRegistry`].
    pub fn meta(&self) -> ConfigEntryMeta {
        let (default_value_string, fallback_key, is_optional) = match &self.kind {
            ConfigEntryKind::WithDefault(_)
            | ConfigEntryKind::WithDefaultFn(_)
            | ConfigEntryKind::WithDefaultString(_) => {
                (Some(self.default_value_string()), None, false)
            }
            ConfigEntryKind::Optional => (None, None, true),
            ConfigEntryKind::Fallback(fb) => (None, Some(fb.key().to_string()), false),
        };
        ConfigEntryMeta {
            key: self.key.clone(),
            default_value_string,
            fallback_key,
            alternatives: self.alternatives.iter().map(|a| a.key.clone()).collect(),
            doc: self.doc.clone(),
            is_public: self.is_public,
            categories: self.categories.clone(),
            is_dynamic: self.is_dynamic,
            version: self.version.clone(),
            is_optional,
        }
    }

    /// Reads the raw substituted string value from `reader`, checking `prepended_key`, `key`,
    /// and `alternatives` in order.
    pub fn read_string(&self, reader: &ConfigReader) -> Result<Option<String>> {
        let prepended = match &self.prepended_key {
            Some(pk) => reader.get(pk)?,
            None => None,
        };

        let mut main_val = reader.get(&self.key)?;
        if main_val.is_none() {
            for alt in &self.alternatives {
                if let Some(raw) = reader.get(&alt.key)? {
                    main_val = Some(alt.translate(&raw));
                    break;
                }
            }
        }

        match (prepended, main_val) {
            (Some(p), Some(m)) => Ok(Some(format!("{p}{}{m}", self.prepend_separator))),
            (Some(p), None) => Ok(Some(p)),
            (None, Some(m)) => Ok(Some(m)),
            (None, None) => Ok(None),
        }
    }

    /// Reads and parses this configuration entry from `reader`.
    pub fn read_from(&self, reader: &ConfigReader) -> Result<T> {
        let raw = self.read_string(reader)?;
        match &self.kind {
            ConfigEntryKind::WithDefault(default) => match raw {
                Some(v) => (self.value_converter)(&v),
                None => Ok(default.clone()),
            },
            ConfigEntryKind::WithDefaultFn(default_fn) => match raw {
                Some(v) => (self.value_converter)(&v),
                None => Ok(default_fn()),
            },
            ConfigEntryKind::WithDefaultString(default_str) => {
                let effective = match raw {
                    Some(v) => v,
                    None => reader.substitute(default_str)?,
                };
                (self.value_converter)(&effective)
            }
            ConfigEntryKind::Fallback(fallback) => match raw {
                Some(v) => (self.value_converter)(&v),
                None => fallback.read_from(reader),
            },
            ConfigEntryKind::Optional => match raw {
                Some(v) => (self.value_converter)(&v),
                None => {
                    // For Optional entries, `T` is always `Option<U>` and `value_converter` is only
                    // invoked when `Some(v)` is present. Passing an empty sentinel through a
                    // dedicated path is handled cleanly via `OptionalConfigEntry` below, and we
                    // guarantee `ConfigEntryKind::Optional` is only constructed for `Option<U>`.
                    (self.value_converter)("\0__CELEBORN_OPTIONAL_NONE__")
                }
            },
        }
    }
}

impl<T: Clone + Send + Sync + 'static> fmt::Display for ConfigEntry<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "ConfigEntry(key={}, defaultValue={}, doc={}, public={}, version={})",
            self.key,
            self.default_value_string(),
            self.doc,
            self.is_public,
            self.version
        )
    }
}

impl<T: Clone + Send + Sync + 'static> fmt::Debug for ConfigEntry<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ConfigEntry")
            .field("key", &self.key)
            .field("default_value", &self.default_value_string())
            .field("public", &self.is_public)
            .field("dynamic", &self.is_dynamic)
            .field("version", &self.version)
            .finish()
    }
}

const OPTIONAL_NONE_SENTINEL: &str = "\0__CELEBORN_OPTIONAL_NONE__";

/// Builder for defining a Celeborn configuration key and its metadata before selecting its type.
///
/// Mirrors `org.apache.celeborn.common.internal.config.ConfigBuilder`.
#[derive(Clone)]
pub struct ConfigBuilder {
    key: String,
    prepended_key: Option<String>,
    prepend_separator: String,
    is_public: bool,
    doc: String,
    categories: Vec<String>,
    is_dynamic: bool,
    version: String,
    on_create: Option<OnCreateCallback>,
    alternatives: Vec<AlternativeKey>,
}

impl ConfigBuilder {
    /// Starts building a configuration entry for `key`.
    pub fn new(key: impl Into<String>) -> Self {
        Self {
            key: key.into(),
            prepended_key: None,
            prepend_separator: String::new(),
            is_public: true,
            doc: String::new(),
            categories: Vec::new(),
            is_dynamic: false,
            version: String::new(),
            on_create: None,
            alternatives: Vec::new(),
        }
    }

    /// Returns the configuration key being built.
    #[inline]
    pub fn key(&self) -> &str {
        &self.key
    }

    /// Marks this configuration as internal (`is_public = false`).
    pub fn internal(mut self) -> Self {
        self.is_public = false;
        self
    }

    /// Sets configuration categories (e.g. `["worker", "storage"]`).
    pub fn categories<I, S>(mut self, categories: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        self.categories = categories.into_iter().map(Into::into).collect();
        self
    }

    /// Marks this configuration as dynamically updatable.
    pub fn dynamic(mut self) -> Self {
        self.is_dynamic = true;
        self
    }

    /// Attaches documentation text to this configuration entry.
    pub fn doc(mut self, doc: impl Into<String>) -> Self {
        self.doc = doc.into();
        self
    }

    /// Sets the Celeborn release version in which this configuration was added.
    pub fn version(mut self, version: impl Into<String>) -> Self {
        self.version = version.into();
        self
    }

    /// Registers a callback invoked with [`ConfigEntryMeta`] when the entry is created.
    pub fn on_create<F>(mut self, callback: F) -> Self
    where
        F: Fn(&ConfigEntryMeta) + Send + Sync + 'static,
    {
        self.on_create = Some(Arc::new(callback));
        self
    }

    /// Configures this entry to automatically register in [`global_config_registry`] on creation.
    pub fn register_global(self) -> Self {
        self.on_create(|meta| {
            global_config_registry().register_or_replace(meta.clone());
        })
    }

    /// Prepends another key's value separated by `separator` (string configs only).
    pub fn with_prepended(mut self, key: impl Into<String>, separator: impl Into<String>) -> Self {
        self.prepended_key = Some(key.into());
        self.prepend_separator = separator.into();
        self
    }

    /// Adds an alternative (deprecated) configuration key without value translation.
    pub fn with_alternative(mut self, key: impl Into<String>) -> Self {
        self.alternatives.push(AlternativeKey::new(key));
        self
    }

    /// Adds an alternative (deprecated) configuration key with a value translator.
    pub fn with_alternative_translator<F>(mut self, key: impl Into<String>, translator: F) -> Self
    where
        F: Fn(&str) -> String + Send + Sync + 'static,
    {
        self.alternatives
            .push(AlternativeKey::with_translator(key, translator));
        self
    }

    /// Validates that `with_prepended` was not configured on a non-string entry.
    pub fn check_prepend_config(&self) -> Result<()> {
        if self.prepended_key.is_some() {
            return Err(CelebornError::invalid_config(format!(
                "{} type must be string if prepend used",
                self.key
            )));
        }
        Ok(())
    }

    fn assert_no_prepend(&self) {
        if let Err(e) = self.check_prepend_config() {
            panic!("{e}");
        }
    }

    /// Creates a typed builder for `i32` values.
    pub fn int_conf(self) -> TypedConfigBuilder<i32> {
        self.assert_no_prepend();
        let key = self.key.clone();
        TypedConfigBuilder::new(
            self,
            Arc::new(move |s| parse_number::<i32>(s, &key, "int")),
            Arc::new(|v: &i32| v.to_string()),
        )
    }

    /// Creates a typed builder for `i64` values.
    pub fn long_conf(self) -> TypedConfigBuilder<i64> {
        self.assert_no_prepend();
        let key = self.key.clone();
        TypedConfigBuilder::new(
            self,
            Arc::new(move |s| parse_number::<i64>(s, &key, "long")),
            Arc::new(|v: &i64| v.to_string()),
        )
    }

    /// Creates a typed builder for `f64` values.
    pub fn double_conf(self) -> TypedConfigBuilder<f64> {
        self.assert_no_prepend();
        let key = self.key.clone();
        TypedConfigBuilder::new(
            self,
            Arc::new(move |s| parse_number::<f64>(s, &key, "double")),
            Arc::new(|v: &f64| v.to_string()),
        )
    }

    /// Creates a typed builder for `bool` values.
    pub fn boolean_conf(self) -> TypedConfigBuilder<bool> {
        self.assert_no_prepend();
        let key = self.key.clone();
        TypedConfigBuilder::new(
            self,
            Arc::new(move |s| parse_bool(s, &key)),
            Arc::new(|v: &bool| v.to_string()),
        )
    }

    /// Creates a typed builder for `String` values.
    pub fn string_conf(self) -> TypedConfigBuilder<String> {
        TypedConfigBuilder::new(
            self,
            Arc::new(|s| Ok(s.to_string())),
            Arc::new(|v: &String| v.clone()),
        )
    }

    /// Creates a typed builder for time duration values expressed in `unit`.
    pub fn time_conf(self, unit: TimeUnit) -> TypedConfigBuilder<i64> {
        self.assert_no_prepend();
        TypedConfigBuilder::new(
            self,
            Arc::new(move |s| parse_time_string_as(s, unit)),
            Arc::new(move |v: &i64| time_to_string(*v, unit)),
        )
    }

    /// Creates a typed builder for byte size values expressed in `unit`.
    pub fn bytes_conf(self, unit: ByteUnit) -> TypedConfigBuilder<i64> {
        self.assert_no_prepend();
        TypedConfigBuilder::new(
            self,
            Arc::new(move |s| parse_signed_byte_string_as(s, unit)),
            Arc::new(move |v: &i64| byte_to_string(*v, unit)),
        )
    }

    /// Creates a typed builder for regular expressions (`regex::Regex`).
    pub fn regex_conf(self) -> TypedConfigBuilder<Regex> {
        self.assert_no_prepend();
        let key = self.key.clone();
        TypedConfigBuilder::new(
            self,
            Arc::new(move |s| parse_regex(s, &key)),
            Arc::new(|r: &Regex| r.as_str().to_string()),
        )
    }

    /// Creates a [`ConfigEntry`] that falls back to `fallback` when this key is unset.
    pub fn fallback_conf<T: Clone + Send + Sync + 'static>(
        self,
        fallback: Arc<ConfigEntry<T>>,
    ) -> ConfigEntry<T> {
        let entry = ConfigEntry {
            key: self.key,
            prepended_key: self.prepended_key,
            prepend_separator: self.prepend_separator,
            alternatives: self.alternatives,
            value_converter: Arc::clone(&fallback.value_converter),
            string_converter: Arc::clone(&fallback.string_converter),
            doc: self.doc,
            is_public: self.is_public,
            categories: self.categories,
            is_dynamic: self.is_dynamic,
            version: self.version,
            kind: ConfigEntryKind::Fallback(fallback),
        };
        if let Some(ref cb) = self.on_create {
            cb(&entry.meta());
        }
        entry
    }
}

/// Type-safe configuration builder supporting transformations, validation, sequence lifting,
/// and entry finalization.
///
/// Mirrors `org.apache.celeborn.common.internal.config.TypedConfigBuilder`.
pub struct TypedConfigBuilder<T> {
    parent: ConfigBuilder,
    converter: ValueConverter<T>,
    string_converter: StringConverter<T>,
}

impl<T: Clone + Send + Sync + 'static> TypedConfigBuilder<T> {
    /// Creates a new `TypedConfigBuilder` from a [`ConfigBuilder`] and conversion functions.
    pub fn new(
        parent: ConfigBuilder,
        converter: ValueConverter<T>,
        string_converter: StringConverter<T>,
    ) -> Self {
        Self {
            parent,
            converter,
            string_converter,
        }
    }

    /// Applies an infallible transformation to parsed values.
    pub fn transform<F>(mut self, f: F) -> Self
    where
        F: Fn(T) -> T + Send + Sync + 'static,
    {
        let prev = self.converter;
        self.converter = Arc::new(move |s| prev(s).map(&f));
        self
    }

    /// Applies a fallible transformation or custom validator to parsed values.
    pub fn try_transform<F>(mut self, f: F) -> Self
    where
        F: Fn(T) -> Result<T> + Send + Sync + 'static,
    {
        let prev = self.converter;
        self.converter = Arc::new(move |s| prev(s).and_then(&f));
        self
    }

    /// Validates parsed values against `validator`, returning `error_msg` on failure.
    pub fn check_value<F>(mut self, validator: F, error_msg: impl Into<String>) -> Self
    where
        F: Fn(&T) -> bool + Send + Sync + 'static,
    {
        let key = self.parent.key.clone();
        let error_msg = error_msg.into();
        let str_conv = Arc::clone(&self.string_converter);
        let prev = self.converter;
        self.converter = Arc::new(move |s| {
            let v = prev(s)?;
            if !validator(&v) {
                return Err(CelebornError::invalid_config(format!(
                    "'{}' in {key} is invalid. {error_msg}",
                    str_conv(&v)
                )));
            }
            Ok(v)
        });
        self
    }

    /// Validates that parsed values belong to `valid_values`.
    pub fn check_values<I>(mut self, valid_values: I) -> Self
    where
        T: PartialEq,
        I: IntoIterator<Item = T>,
    {
        let valid: Vec<T> = valid_values.into_iter().collect();
        let key = self.parent.key.clone();
        let str_conv = Arc::clone(&self.string_converter);
        let valid_display: String = valid
            .iter()
            .map(|v| str_conv(v))
            .collect::<Vec<_>>()
            .join(", ");
        let prev = self.converter;
        self.converter = Arc::new(move |s| {
            let v = prev(s)?;
            if !valid.contains(&v) {
                return Err(CelebornError::invalid_config(format!(
                    "The value of {key} should be one of {valid_display}, but was {}",
                    str_conv(&v)
                )));
            }
            Ok(v)
        });
        self
    }

    /// Lifts this config builder to parse a comma-separated sequence (`Vec<T>`).
    pub fn into_sequence(self) -> TypedConfigBuilder<Vec<T>> {
        let item_conv = self.converter;
        let item_str = self.string_converter;
        TypedConfigBuilder {
            parent: self.parent,
            converter: Arc::new(move |s| {
                string_to_seq(s)
                    .into_iter()
                    .map(|part| item_conv(&part))
                    .collect()
            }),
            string_converter: Arc::new(move |items: &Vec<T>| {
                items
                    .iter()
                    .map(|item| item_str(item))
                    .collect::<Vec<_>>()
                    .join(",")
            }),
        }
    }

    /// Finalizes an optional [`ConfigEntry<Option<T>>`] without a default value.
    pub fn create_optional(self) -> OptionalConfigEntry<T> {
        let raw_conv = self.converter;
        let raw_str = self.string_converter;
        let entry = ConfigEntry {
            key: self.parent.key,
            prepended_key: self.parent.prepended_key,
            prepend_separator: self.parent.prepend_separator,
            alternatives: self.parent.alternatives,
            value_converter: Arc::new(move |s| {
                if s == OPTIONAL_NONE_SENTINEL {
                    Ok(None)
                } else {
                    raw_conv(s).map(Some)
                }
            }),
            string_converter: Arc::new(move |opt: &Option<T>| {
                opt.as_ref().map(|v| raw_str(v)).unwrap_or_default()
            }),
            doc: self.parent.doc,
            is_public: self.parent.is_public,
            categories: self.parent.categories,
            is_dynamic: self.parent.is_dynamic,
            version: self.parent.version,
            kind: ConfigEntryKind::Optional,
        };
        if let Some(ref cb) = self.parent.on_create {
            cb(&entry.meta());
        }
        entry
    }

    /// Finalizes a [`ConfigEntry<T>`] with a typed default value, returning an error if the
    /// default fails validation/conversion.
    ///
    /// For `String` entries, routes through string-default handling so `${...}` variable
    /// substitution applies to default values identically to Scala's `TypedConfigBuilder`.
    pub fn try_create_with_default(self, default: T) -> Result<ConfigEntry<T>> {
        if TypeId::of::<T>() == TypeId::of::<String>() {
            let default_str = (self.string_converter)(&default);
            return Ok(self.create_with_default_string(default_str));
        }

        let transformed_default = (self.converter)(&(self.string_converter)(&default))?;
        let entry = ConfigEntry {
            key: self.parent.key,
            prepended_key: self.parent.prepended_key,
            prepend_separator: self.parent.prepend_separator,
            alternatives: self.parent.alternatives,
            value_converter: self.converter,
            string_converter: self.string_converter,
            doc: self.parent.doc,
            is_public: self.parent.is_public,
            categories: self.parent.categories,
            is_dynamic: self.parent.is_dynamic,
            version: self.parent.version,
            kind: ConfigEntryKind::WithDefault(transformed_default),
        };
        if let Some(ref cb) = self.parent.on_create {
            cb(&entry.meta());
        }
        Ok(entry)
    }

    /// Finalizes a [`ConfigEntry<T>`] with a typed default value, panicking if the default
    /// violates the entry's own validators.
    pub fn create_with_default(self, default: T) -> ConfigEntry<T> {
        self.try_create_with_default(default)
            .expect("default value must satisfy config entry validators")
    }

    /// Finalizes a [`ConfigEntry<T>`] whose default value is computed lazily via `default_fn`.
    pub fn create_with_default_fn<F>(self, default_fn: F) -> ConfigEntry<T>
    where
        F: Fn() -> T + Send + Sync + 'static,
    {
        let entry = ConfigEntry {
            key: self.parent.key,
            prepended_key: self.parent.prepended_key,
            prepend_separator: self.parent.prepend_separator,
            alternatives: self.parent.alternatives,
            value_converter: self.converter,
            string_converter: self.string_converter,
            doc: self.parent.doc,
            is_public: self.parent.is_public,
            categories: self.parent.categories,
            is_dynamic: self.parent.is_dynamic,
            version: self.parent.version,
            kind: ConfigEntryKind::WithDefaultFn(Arc::new(default_fn)),
        };
        if let Some(ref cb) = self.parent.on_create {
            cb(&entry.meta());
        }
        entry
    }

    /// Finalizes a [`ConfigEntry<T>`] whose default value is specified as a string (allowing
    /// `${...}` variable expansion when read).
    pub fn create_with_default_string(self, default: impl Into<String>) -> ConfigEntry<T> {
        let entry = ConfigEntry {
            key: self.parent.key,
            prepended_key: self.parent.prepended_key,
            prepend_separator: self.parent.prepend_separator,
            alternatives: self.parent.alternatives,
            value_converter: self.converter,
            string_converter: self.string_converter,
            doc: self.parent.doc,
            is_public: self.parent.is_public,
            categories: self.parent.categories,
            is_dynamic: self.parent.is_dynamic,
            version: self.parent.version,
            kind: ConfigEntryKind::WithDefaultString(default.into()),
        };
        if let Some(ref cb) = self.parent.on_create {
            cb(&entry.meta());
        }
        entry
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn byte_unit_conversions_and_overflow() {
        assert_eq!(ByteUnit::KiB.to_bytes(1).unwrap(), 1024);
        assert_eq!(ByteUnit::MiB.to_kib(1).unwrap(), 1024);
        assert_eq!(ByteUnit::GiB.to_mib(2).unwrap(), 2048);
        assert_eq!(ByteUnit::Byte.to_kib(2047).unwrap(), 1);
        assert_eq!(ByteUnit::KiB.convert_from(1, ByteUnit::MiB).unwrap(), 1024);
        assert_eq!(ByteUnit::PiB.to_tib(1).unwrap(), 1024);

        assert!(ByteUnit::Byte.to_bytes(-1).is_err());
        assert!(ByteUnit::PiB.convert_to(i64::MAX, ByteUnit::Byte).is_err());
    }

    #[test]
    fn time_and_byte_string_parsers_match_java_utils() {
        assert_eq!(parse_time_string_as_ms("100").unwrap(), 100);
        assert_eq!(parse_time_string_as_ms("50s").unwrap(), 50_000);
        assert_eq!(parse_time_string_as_ms("250us").unwrap(), 0);
        assert_eq!(parse_time_string_as_ms("2m").unwrap(), 120_000);
        assert_eq!(parse_time_string_as_ms("2min").unwrap(), 120_000);
        assert_eq!(parse_time_string_as_ms("1h").unwrap(), 3_600_000);
        assert_eq!(parse_time_string_as_ms("1d").unwrap(), 86_400_000);
        assert_eq!(parse_time_string_as_sec("2m").unwrap(), 120);
        assert_eq!(parse_time_string_as_ms("-1s").unwrap(), -1_000);
        assert_eq!(
            parse_time_string_as("500ms", TimeUnit::Microseconds).unwrap(),
            500_000
        );
        assert!(parse_time_string_as_ms("10ns").is_err());
        assert!(parse_time_string_as_ms("abc").is_err());
        assert_eq!(
            parse_duration("5s", TimeUnit::Milliseconds).unwrap(),
            Duration::from_secs(5)
        );
        assert!(parse_duration("-1s", TimeUnit::Milliseconds).is_err());

        assert_eq!(parse_byte_string_as_bytes("50b").unwrap(), 50);
        assert_eq!(parse_byte_string_as_bytes("100k").unwrap(), 100 * 1024);
        assert_eq!(parse_byte_string_as_bytes("100kb").unwrap(), 100 * 1024);
        assert_eq!(parse_byte_string_as_bytes("100kib").unwrap(), 100 * 1024);
        assert_eq!(parse_byte_string_as_bytes("100ki").unwrap(), 100 * 1024);
        assert_eq!(parse_byte_string_as_mb("2g").unwrap(), 2 * 1024);
        assert_eq!(parse_byte_string_as_gb("1t").unwrap(), 1024);
        assert_eq!(parse_byte_string_as_kb("2048b").unwrap(), 2);
        assert_eq!(
            parse_signed_byte_string_as("-1", ByteUnit::Byte).unwrap(),
            -1
        );
        assert_eq!(
            parse_signed_byte_string_as("-64m", ByteUnit::MiB).unwrap(),
            -64
        );
        assert!(parse_byte_string_as_bytes("-1").is_err());
        assert!(parse_byte_string_as_bytes("1.5g").is_err());
        assert!(parse_byte_string_as_bytes("10x").is_err());
    }

    #[test]
    fn config_reader_variable_substitution_and_cycle_detection() {
        let registry = Arc::new(ConfigRegistry::new());
        let base_entry = ConfigBuilder::new("celeborn.test.base")
            .string_conf()
            .create_with_default("/var/celeborn".to_string());
        registry.register(base_entry.meta()).unwrap();

        let fallback_entry =
            ConfigBuilder::new("celeborn.test.fallback").fallback_conf(Arc::new(base_entry));
        registry.register(fallback_entry.meta()).unwrap();

        let mut map = HashMap::new();
        map.insert(
            "celeborn.test.dir".to_string(),
            "${celeborn.test.fallback}/data/${env:MY_NODE}/${system:sys.id}".to_string(),
        );
        map.insert(
            "celeborn.test.unresolved".to_string(),
            "${unknown.var}/x".to_string(),
        );
        map.insert(
            "celeborn.test.a".to_string(),
            "${celeborn.test.b}".to_string(),
        );
        map.insert(
            "celeborn.test.b".to_string(),
            "${celeborn.test.a}".to_string(),
        );

        let mut reader = ConfigReader::from_map(map).with_registry(registry);
        reader.bind_env(Arc::new(EnvProvider::with_lookup(|k| {
            (k == "MY_NODE").then(|| "worker-01".to_string())
        })));
        let mut sys = HashMap::new();
        sys.insert("sys.id".to_string(), "42".to_string());
        reader.bind_system(Arc::new(SystemProvider::from_map(sys)));

        assert_eq!(
            reader.get("celeborn.test.dir").unwrap().as_deref(),
            Some("/var/celeborn/data/worker-01/42")
        );
        assert_eq!(
            reader.get("celeborn.test.unresolved").unwrap().as_deref(),
            Some("${unknown.var}/x")
        );

        let err = reader
            .get("celeborn.test.a")
            .expect_err("expected circular reference error");
        assert!(err.to_string().contains("Circular reference"));
    }

    #[test]
    fn celeborn_config_provider_filters_namespace_and_resolves_deprecated() {
        let mut raw = HashMap::new();
        raw.insert("celeborn.old.key".to_string(), "10".to_string());
        raw.insert("other.key".to_string(), "ignored".to_string());

        let provider = CelebornConfigProvider::with_deprecated_lookup(
            Arc::new(MapProvider::new(raw)),
            Arc::new(|key, get| {
                if key == "celeborn.new.key" {
                    get("celeborn.old.key").map(|v| format!("{v}s"))
                } else {
                    None
                }
            }),
        );

        assert_eq!(provider.get("other.key"), None);
        assert_eq!(provider.get("celeborn.new.key").as_deref(), Some("10s"));
    }

    #[test]
    fn config_entry_alternatives_prepended_validation_and_fallbacks() {
        let entry = ConfigBuilder::new("celeborn.worker.threads")
            .categories(["worker"])
            .version("0.7.0")
            .doc("Worker threads")
            .with_alternative_translator("celeborn.legacy.threads", |v| {
                let n: i32 = v.parse().unwrap_or(1);
                (n * 2).to_string()
            })
            .int_conf()
            .check_value(|&v| v > 0, "must be positive")
            .create_with_default(4);

        let empty_reader = ConfigReader::from_map(HashMap::new());
        assert_eq!(entry.read_from(&empty_reader).unwrap(), 4);

        let mut alt_map = HashMap::new();
        alt_map.insert("celeborn.legacy.threads".to_string(), "3".to_string());
        let alt_reader = ConfigReader::from_map(alt_map);
        assert_eq!(entry.read_from(&alt_reader).unwrap(), 6);

        let mut bad_map = HashMap::new();
        bad_map.insert("celeborn.worker.threads".to_string(), "0".to_string());
        let bad_reader = ConfigReader::from_map(bad_map);
        let err = entry.read_from(&bad_reader).unwrap_err();
        assert!(err.to_string().contains("must be positive"));

        // Prepended string config.
        let opts_entry = ConfigBuilder::new("celeborn.worker.opts")
            .with_prepended("celeborn.worker.baseOpts", " ")
            .string_conf()
            .create_with_default("-Xmx1g".to_string());
        let mut opts_map = HashMap::new();
        opts_map.insert("celeborn.worker.baseOpts".to_string(), "-Da=1".to_string());
        opts_map.insert("celeborn.worker.opts".to_string(), "-Db=2".to_string());
        let opts_reader = ConfigReader::from_map(opts_map);
        assert_eq!(opts_entry.read_from(&opts_reader).unwrap(), "-Da=1 -Db=2");

        // Prepend check fails for non-string builders.
        assert!(ConfigBuilder::new("celeborn.bad")
            .with_prepended("celeborn.p", " ")
            .check_prepend_config()
            .is_err());

        // Sequence & check_values.
        let mode_entry = ConfigBuilder::new("celeborn.storage.types")
            .string_conf()
            .transform(|s| s.to_ascii_uppercase())
            .check_values(["SSD".to_string(), "HDD".to_string(), "MEMORY".to_string()])
            .into_sequence()
            .create_with_default(vec!["HDD".to_string()]);
        let mut seq_map = HashMap::new();
        seq_map.insert(
            "celeborn.storage.types".to_string(),
            "ssd, hdd, ".to_string(),
        );
        let seq_reader = ConfigReader::from_map(seq_map);
        assert_eq!(
            mode_entry.read_from(&seq_reader).unwrap(),
            vec!["SSD".to_string(), "HDD".to_string()]
        );

        // Optional & fallback to optional.
        let opt_parent = Arc::new(
            ConfigBuilder::new("celeborn.ssl.keystore")
                .string_conf()
                .create_optional(),
        );
        let opt_child =
            ConfigBuilder::new("celeborn.ssl.push.keystore").fallback_conf(Arc::clone(&opt_parent));
        assert_eq!(opt_parent.default_value_string(), UNDEFINED);
        assert_eq!(
            opt_child.default_value_string(),
            "<value of celeborn.ssl.keystore>"
        );
        assert_eq!(opt_child.read_from(&empty_reader).unwrap(), None);

        let mut ssl_map = HashMap::new();
        ssl_map.insert(
            "celeborn.ssl.keystore".to_string(),
            "/tmp/ks.jks".to_string(),
        );
        let ssl_reader = ConfigReader::from_map(ssl_map);
        assert_eq!(
            opt_child.read_from(&ssl_reader).unwrap().as_deref(),
            Some("/tmp/ks.jks")
        );

        // Default string with variable substitution.
        let sub_entry = ConfigBuilder::new("celeborn.worker.recoverPath")
            .string_conf()
            .create_with_default("${env:RECOVER_ROOT}/recover".to_string());
        let mut env_reader = ConfigReader::from_map(HashMap::new());
        env_reader.bind_env(Arc::new(EnvProvider::with_lookup(|k| {
            (k == "RECOVER_ROOT").then(|| "/data".to_string())
        })));
        assert_eq!(sub_entry.read_from(&env_reader).unwrap(), "/data/recover");
    }

    #[test]
    fn network_config_provider_typed_getters() {
        let mut map = HashMap::new();
        map.insert("int.k".to_string(), "42".to_string());
        map.insert("long.k".to_string(), "9999999999".to_string());
        map.insert("double.k".to_string(), "3.5".to_string());
        map.insert("bool.k".to_string(), "TRUE".to_string());

        let provider = MapNetworkConfigProvider::new(map);
        assert_eq!(provider.get_int("int.k", 1).unwrap(), 42);
        assert_eq!(provider.get_int("missing", 7).unwrap(), 7);
        assert_eq!(provider.get_long("long.k", 0).unwrap(), 9_999_999_999);
        assert!((provider.get_double("double.k", 0.0).unwrap() - 3.5).abs() < 1e-9);
        assert!(provider.get_bool("bool.k", false));
        assert!(!provider.get_bool("missing", false));
        assert_eq!(provider.get_or("missing", "fallback"), "fallback");
        assert_eq!(provider.get_all().len(), 4);
    }
}
